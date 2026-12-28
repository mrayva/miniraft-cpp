#include <sqlite3.h>
#include <charconv>
#include <csignal>
#include <optional>
#include <filesystem>
#include <iostream>

#include <miniraft/raft.h>
#include <miniraft/persist.h>
#include <miniraft/durable.h>
#include <miniraft/net/peer_identity.h>
#include <miniraft/net/server.h>
#include "membership_admin.h"
#include "payload_validation.h"
#include "peer_config.h"
#include "storage_intent.h"
#include "tls_options.h"

#include "sql_rsm.h"

template<typename TPoller, typename TSocket>
NNet::TFuture<void> Client(TPoller& poller, TSocket socket, std::function<void(TSocket&)> verifyServer = {}) {
    using TFileHandle = typename TPoller::TFileHandle;
    TFileHandle input{0, poller}; // stdin
    co_await socket.Connect(NNet::TClock::now() + std::chrono::seconds(5));
    if (verifyServer) verifyServer(socket);
    std::cout << "Connected\n";

    NNet::TLine line;
    TCommandRequest header;
    header.Flags = TCommandRequest::EWrite;
    header.Type = static_cast<uint32_t>(TCommandRequest::MessageType);
    auto lineReader = NNet::TLineReader(input, 2*1024);
    auto byteWriter = NNet::TByteWriter(socket);
    const char* sep = " \t\r\n";

    try {
        while ((line = co_await lineReader.Read())) {
            std::string strLine;
            strLine += std::string_view(line.Part1.data(), line.Part1.size());
            strLine += std::string_view(line.Part2.data(), line.Part2.size());
            size_t pos = strLine.find(' ');
            auto prefix = strLine.substr(0, pos);
            TMessageHolder<TMessage> req;

            int flags = 0;
            if (!strcasecmp(prefix.data(), "create") || !strcasecmp(prefix.data(), "insert") || !strcasecmp(prefix.data(), "update")) {
                auto mes = NewHoldedMessage<TWriteSql>(sizeof(TWriteSql) + strLine.size());
                mes->Flags = TCommandRequest::EWrite;
                mes->QuerySize = strLine.size();
                memcpy(mes->Query, strLine.data(), strLine.size());
                req = mes;
            } else if (!strcasecmp(prefix.data(), "select")) {
                auto mes = NewHoldedMessage<TReadSql>(sizeof(TReadSql) + strLine.size());
                mes->QuerySize = strLine.size();
                memcpy(mes->Query, strLine.data(), strLine.size());
                req = mes;
            } else {
                std::cerr << "Cannot parse command: " << strLine << std::endl;
                continue;
            }
            co_await TMessageWriter(socket).Write(std::move(req));
            auto reply = co_await TMessageReader(socket).Read();
            auto res = reply.template Cast<TCommandResponse>();
            auto len = res->Len - sizeof(TCommandResponse);
            std::string_view data(res->Data, len);
            if (res->ErrorCode == TCommandResponse::ApplicationRejected) {
                // Committed and consumed, with no effect: the outcome is certain.
                std::cout << "Rejected at commitIndex " << res->Index << ": " << data << "\n";
            } else if (res->ErrorCode) {
                std::cout << "Request failed (error " << res->ErrorCode
                          << "). A write may still have committed.\n";
            } else {
                std::cout << "commitIndex: " << res->Index << "\n";
                if (!data.empty()) std::cout << data << "\n";
            }
        }
    } catch (const std::exception& ex) {
        std::cout << "Exception: " << ex.what() << "\n";
    }
    co_return;
}

static volatile std::sig_atomic_t TlsReloadRequested = 0;
static void RequestTlsReload(int) { TlsReloadRequested = 1; }

template<typename TPoller, typename TSocket>
NNet::TVoidTask CompactLoop(TPoller& poller, TRaftServer<TSocket>& server,
    std::shared_ptr<IRsm> rsm, uint64_t interval, uint64_t saved) {
    while (true) {
        co_await poller.Sleep(std::chrono::seconds(1));
        try {
            const auto index = co_await server.RunSerializedRaftTask([&](TRaft& raft) {
                if (rsm->LastAppliedIndex <= saved || rsm->LastAppliedIndex - saved < interval)
                    return uint64_t(0);
                return raft.CompactShared()->Index;
            });
            if (index) saved = index;
        } catch (const std::exception& error) {
            std::cerr << "SQL compaction deferred/failed: " << error.what() << "\n";
        }
    }
}

void usage(const char* prog) {
    std::cerr << prog << "--client|--server --id myid --node ip:port:id [--node ip:port:id ...] [--durable [--sync-storage]] [--initialize (create the Raft storage: only the first time a node runs)] [--snapshots entries] [--snapshot-staging-dir path --snapshot-staging-namespace group] [--compaction-certificate-max-term-age terms (0 disables)] [--tls-cert pem --tls-key pem --tls-ca pem [--tls-cluster-id name | --tls-identity cn] [--tls-expiry-warn-days n (7; 0: no early warning)] [--tls-expiry-report-seconds n (86400)] [--tls-crl pem] [client: --tls-expect-node id (with --tls-cluster-id name or --tls-identity cn)] [--peer-config path] [--membership-admin [--membership-admin-from ip] [--membership-admin-cert-name name]] [--client-listen ip:port --client-tls-ca pem [--client-tls-cert pem --client-tls-key pem] [--peers-only-main-port]]]" << "\n";
    exit(0);
}

int main(int argc, char** argv)
{
    signal(SIGPIPE, SIG_IGN);
    std::vector<THost> hosts;
    THost myHost;
    TNodeDict nodes;
    uint32_t id = 0;
    bool server = false;
    bool durable = false;
    bool initialize = false;
    // --durable publishes on an I/O thread unless --sync-storage is given
    // (docs/storage-off-event-loop-design.md).
    bool syncStorage = false;
    uint64_t snapshotInterval = 0;
    std::string snapshotStagingDirectory;
    std::string snapshotStagingNamespace;
    std::optional<uint64_t> certificateMaxTermAge;
    TTlsOptions tlsOptions;
    std::string clientListen, clientTlsCa, clientTlsCert, clientTlsKey;
    bool membershipAdmin = false;  // Follow replicated membership targets.
    std::vector<std::string> membershipAdminFrom, membershipAdminCertNames;
    bool peersOnly = false;
    std::string peerConfig;
    std::vector<uint32_t> learners;
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--server")) {
            server = true;
        } else if (!strcmp(argv[i], "--node")) {
            // address:port:id
            if (i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--node requires a non-empty address:port:id\n";
                return 1;
            }
            try {
                hosts.push_back(THost{argv[++i]});
            } catch (const std::exception& error) {
                std::cerr << "Invalid --node endpoint: " << error.what() << "\n";
                return 1;
            }
        } else if (!strcmp(argv[i], "--id") && i < argc - 1) {
            id = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "--durable")) {
            durable = true;
        } else if (!strcmp(argv[i], "--initialize")) {
            initialize = true;
        } else if (!strcmp(argv[i], "--sync-storage")) {
            syncStorage = true;
        } else if (!strcmp(argv[i], "--snapshots")) {
            if (i + 1 >= argc) { std::cerr << "--snapshots requires a positive entry interval\n"; return 1; }
            const std::string_view value(argv[++i]);
            const auto result = std::from_chars(value.data(), value.data() + value.size(), snapshotInterval);
            if (result.ec != std::errc{} || result.ptr != value.data() + value.size() || !snapshotInterval) {
                std::cerr << "--snapshots requires a positive entry interval\n"; return 1;
            }
        } else if (!strcmp(argv[i], "--snapshot-staging-dir")) {
            if (!snapshotStagingDirectory.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--snapshot-staging-dir requires one directory\n"; return 1;
            }
            snapshotStagingDirectory = argv[++i];
        } else if (!strcmp(argv[i], "--snapshot-staging-namespace")) {
            if (!snapshotStagingNamespace.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--snapshot-staging-namespace requires one stable group name\n"; return 1;
            }
            snapshotStagingNamespace = argv[++i];
        } else if (!strcmp(argv[i], "--compaction-certificate-max-term-age")) {
            uint64_t terms = 0;
            const std::string_view value(i + 1 < argc ? argv[++i] : "");
            const auto result = std::from_chars(value.data(), value.data() + value.size(), terms);
            if (certificateMaxTermAge || value.empty() || result.ec != std::errc{} ||
                    result.ptr != value.data() + value.size()) {
                std::cerr << "--compaction-certificate-max-term-age requires one term count (0 disables)\n";
                return 1;
            }
            certificateMaxTermAge = terms;
        } else if (!strcmp(argv[i], "--peer-config")) {
            if (!peerConfig.empty() || i + 1 >= argc || !argv[i + 1][0]) {
                std::cerr << "--peer-config requires one path\n"; return 1;
            }
            peerConfig = argv[++i];
        } else if (!strcmp(argv[i], "--membership-admin")) {
            membershipAdmin = true;
        } else if (!strcmp(argv[i], "--membership-admin-from") ||
                   !strcmp(argv[i], "--membership-admin-cert-name")) {
            auto& list = !strcmp(argv[i], "--membership-admin-from") ? membershipAdminFrom
                                                                      : membershipAdminCertNames;
            if (i + 1 >= argc || !argv[i + 1][0]) { std::cerr << argv[i] << " requires a value\n"; return 1; }
            list.push_back(argv[++i]);
        } else if (!strcmp(argv[i], "--peers-only-main-port")) {
            peersOnly = true;
        } else if (!strcmp(argv[i], "--client-listen") || !strcmp(argv[i], "--client-tls-ca") ||
                   !strcmp(argv[i], "--client-tls-cert") || !strcmp(argv[i], "--client-tls-key")) {
            std::string& target = !strcmp(argv[i], "--client-listen") ? clientListen
                : !strcmp(argv[i], "--client-tls-ca") ? clientTlsCa
                : !strcmp(argv[i], "--client-tls-cert") ? clientTlsCert : clientTlsKey;
            if (i + 1 >= argc || !argv[i + 1][0] || !target.empty()) {
                std::cerr << argv[i] << " requires one value\n"; return 1;
            }
            target = argv[++i];
        } else if (std::string tlsError; tlsOptions.Take(argc, argv, i, tlsError)) {
            if (!tlsError.empty()) { std::cerr << tlsError << "\n"; return 1; }
        } else if (!strcmp(argv[i], "--help")) {
            usage(argv[0]);
        } else if (strcmp(argv[i], "--client")) { // Client mode is the default.
            std::cerr << "Unknown or incomplete argument: " << argv[i] << "\n";
            return 1;
        }
    }

    NPeerIdentity::TPolicy tlsPolicy;
    if (const auto problem = tlsOptions.Validate(server, tlsPolicy); !problem.empty()) {
        std::cerr << problem << "\n"; return 1;
    }
    const bool tls = tlsOptions.Enabled();
    if (clientListen.empty() != clientTlsCa.empty()) {
        std::cerr << "--client-listen and --client-tls-ca go together\n"; return 1;
    }
    if (clientTlsCert.empty() != clientTlsKey.empty() || (!clientTlsCert.empty() && clientListen.empty())) {
        std::cerr << "--client-tls-cert and --client-tls-key go together and need --client-listen\n"; return 1;
    }
    if (!peerConfig.empty()) {
        if (!server || !durable || !hosts.empty()) {
            std::cerr << "--peer-config requires --server --durable and replaces --node\n"; return 1;
        }
        try {
            LoadPeerConfig(peerConfig, hosts, learners);
            if (std::none_of(hosts.begin(), hosts.end(), [id](const THost& host) { return host.Id == id; }))
                throw std::invalid_argument("Local node ID is missing from peer config");
        } catch (const std::exception& error) {
            std::cerr << error.what() << "\n";
            return 1;
        }
    }
    if (!server && (membershipAdmin || !membershipAdminFrom.empty() || !membershipAdminCertNames.empty())) {
        std::cerr << "The --membership-admin options require --server\n"; return 1;
    }
    if (membershipAdmin && !durable) { std::cerr << "--membership-admin requires --durable\n"; return 1; }
    if ((!membershipAdminFrom.empty() || !membershipAdminCertNames.empty()) && !membershipAdmin) {
        std::cerr << "--membership-admin-from and --membership-admin-cert-name require --membership-admin\n";
        return 1;
    }
    if (!membershipAdminCertNames.empty()) {
        if (!tls || tlsPolicy.Source != NPeerIdentity::ESource::SanUri) {
            std::cerr << "--membership-admin-cert-name needs TLS with the san identity and a cluster id\n";
            return 1;
        }
        for (const auto& name : membershipAdminCertNames)
            if (!NPeerIdentity::IsValidClusterId(name)) {
                std::cerr << "--membership-admin-cert-name takes letters, digits, '.', '_' and '-'\n"; return 1;
            }
    }
    if (peersOnly && clientListen.empty()) {
        std::cerr << "--peers-only-main-port needs --client-listen\n"; return 1;
    }
    if (!clientListen.empty()) {
        if (!server || !tls) { std::cerr << "--client-listen needs --server and TLS\n"; return 1; }
        try { THost{clientListen + ":1"}; }
        catch (const std::invalid_argument&) { std::cerr << "--client-listen requires ip:port\n"; return 1; }
    }
    if (tls) tlsOptions.ReportCertificateExpiry();
    if (certificateMaxTermAge && !server) {
        std::cerr << "--compaction-certificate-max-term-age requires --server\n"; return 1;
    }
    if (syncStorage && (!server || !durable)) {
        std::cerr << "--sync-storage requires --server --durable\n"; return 1;
    }
    if (snapshotInterval && (!server || !durable)) {
        std::cerr << "--snapshots requires --server --durable\n"; return 1;
    }
    if (!server && hosts.empty()) {
        std::cerr << "Client requires at least one --node address:port:id\n";
        return 1;
    }
    if (!snapshotStagingDirectory.empty()) {
#ifdef __linux__
        std::error_code error;
        if (!TRaft::TLogLimits::IsValidSnapshotStagingNamespace(snapshotStagingNamespace) ||
            !server || !durable ||
            !std::filesystem::is_directory(snapshotStagingDirectory, error)) {
            std::cerr << "--snapshot-staging-dir requires --server --durable, a valid group namespace, and an existing directory\n";
            return 1;
        }
        // Checked now: otherwise every checkpoint and received snapshot fails.
        if (const auto problem = TRaft::TLogLimits::SnapshotStagingDirectoryProblem(snapshotStagingDirectory); !problem.empty()) {
            std::cerr << "--snapshot-staging-dir: " << problem << "\n";
            return 1;
        }
#else
        std::cerr << "--snapshot-staging-dir requires Linux\n"; return 1;
#endif
    } else if (!snapshotStagingNamespace.empty()) {
        std::cerr << "--snapshot-staging-namespace requires --snapshot-staging-dir\n"; return 1;
    }

    using TPoller = NNet::TDefaultPoller;
    std::shared_ptr<ITimeSource> timeSource = std::make_shared<TTimeSource>();
    NNet::TLoop<TPoller> loop;

    if (server) {
        // One body for plain TCP and for mutual TLS: TSock is the socket type
        // of every peer and of the listener.
        auto serve = [&]<typename TSock>(
                std::function<TSock(const NNet::TAddress&)> makeSocket,
                std::function<TSock(TPoller::TSocket&&)> makeListener,
                std::function<std::optional<uint32_t>(const TSock&)> resolver,
                std::function<void()> reloadTls,
                std::function<TSock(TPoller::TSocket&&)> makeClientListener) -> int {
            const auto makeEndpoint = [&](const THost& host) {
                return std::make_shared<TNode<TSock>>(
                    [&](const NNet::TAddress& addr) { return makeSocket(addr); },
                    std::to_string(host.Id), NNet::TAddress{host.Address, host.Port}, timeSource);
            };
            for (auto& host : hosts) {
                if (!host) {
                    std::cerr << "Empty host\n"; return 1;
                }
                if (host.Id == id) {
                    myHost = host;
                } else {
                    nodes[host.Id] = makeEndpoint(host);
                }
            }

            if (!myHost) {
                std::cerr << "Host not found\n"; return 1;
            }
            tlsOptions.WarnIfUnauthenticated(myHost.Address);

            if (!CheckStorageIntent("sql_state", myHost.Id, initialize)) return 1;
            auto sqlRsm = std::make_shared<TSql>("sql_file.db", myHost.Id);
            std::shared_ptr<IRsm> rsm = sqlRsm;
            TApplicationSnapshotGenerationResolver generationResolver;
    #ifdef __linux__
            generationResolver =
                [sqlRsm](const TApplicationSnapshotGenerationReference& reference) {
                    return sqlRsm->ResolveSnapshotGeneration(reference);
                };
    #endif
            std::shared_ptr<IState> state = durable
                ? std::static_pointer_cast<IState>(std::make_shared<TDurableState>(
                    "sql_state", myHost.Id, TDurableState::TOptions{.AsyncPublication = !syncStorage,
                        .Open = initialize ? TDurableState::EOpen::CreateNew : TDurableState::EOpen::OpenExisting},
                    TDurableState::THook{}, generationResolver))
                : std::static_pointer_cast<IState>(std::make_shared<TDiskState>(
                    "sql_state", myHost.Id, TDiskState::TCommitHook{}, true, generationResolver));
    #ifdef __linux__
            sqlRsm->ReconcileSnapshotGenerations(state->GetApplicationSnapshotGenerationReference());
    #endif
            TRaft::TLogLimits logLimits;
            logLimits.SnapshotStagingDirectory = std::move(snapshotStagingDirectory);
            logLimits.SnapshotStagingNamespace = std::move(snapshotStagingNamespace);
            if (certificateMaxTermAge) logLimits.CompactionCertificateMaxTermAge = *certificateMaxTermAge;
            auto raft = std::make_shared<TRaft>(state, myHost.Id, nodes,
                learners, std::move(logLimits));
            const auto savedSnapshot = state->SnapshotIndex;
            TPoller::TSocket socket(NNet::TAddress{myHost.Address, myHost.Port}, loop.Poller());
    #ifdef __linux__
            // Always, and before listening: the default action of SIGHUP
            // ends the process, even one with nothing to reload.
            {
                struct sigaction action{};
                action.sa_handler = RequestTlsReload;
                sigemptyset(&action.sa_mask);
                if (sigaction(SIGHUP, &action, nullptr) != 0) {
                    std::cerr << "Cannot install the SIGHUP reload handler\n";
                    return 1;
                }
            }
    #endif
            socket.Bind();
            socket.Listen();
            std::optional<TPoller::TSocket> clientSocket;
            if (makeClientListener) {
                const THost clientHost{clientListen + ":1"};
                clientSocket.emplace(NNet::TAddress{clientHost.Address, clientHost.Port}, loop.Poller());
                clientSocket->Bind();
                clientSocket->Listen();
            }
            TRaftServer server(loop.Poller(), makeListener(std::move(socket)), raft, rsm, nodes, timeSource,
                {}, {}, {}, resolver, {}, {}, {}, tls ? EPeerAuthMode::Required : EPeerAuthMode::Disabled);
            if (clientSocket) server.SetClientListener(makeClientListener(std::move(*clientSocket)));
            if (peersOnly) server.SetPeersOnlyOnMainListener();
            if (membershipAdmin) {
                // Addresses in membership targets are "ip:port".
                server.SetMembershipEndpointFactory([&](uint32_t peerId, const std::string& address) {
                    return makeEndpoint(THost(address + ":" + std::to_string(peerId)));
                });
                server.SetMembershipTargetFile("state.membership-target." + std::to_string(myHost.Id));
                if (!membershipAdminFrom.empty() || !membershipAdminCertNames.empty())
                    server.SetMembershipAdminAuthorizer(MakeMembershipAdminAuthorizer<TSock>(
                        membershipAdminFrom, membershipAdminCertNames, tlsPolicy.ClusterId));
            }
            server.Serve();
            if (snapshotInterval) CompactLoop(loop.Poller(), server, rsm, snapshotInterval, savedSnapshot);
    #ifdef __linux__
            {
                auto nextExpiryReport = std::chrono::steady_clock::now() +
                    std::chrono::seconds(tlsOptions.ExpiryReportSeconds);
                for (;;) {
                    loop.Step();
                    if (reloadTls) tlsOptions.ReportExpiryIfDue(nextExpiryReport);
                    if (!TlsReloadRequested) continue;
                    TlsReloadRequested = 0;
                    if (!reloadTls && peerConfig.empty()) std::cerr << "SIGHUP: nothing to reload\n";
                    if (!peerConfig.empty()) {
                        try {
                            ReloadPeerConfig(peerConfig, myHost.Id, hosts, learners, server, makeEndpoint);
                        } catch (const std::exception& error) {
                            std::cerr << "Peer config reload failed: " << error.what() << "\n";
                        }
                    }
                    if (reloadTls) {
                        try {
                            reloadTls();
                            std::cerr << "TLS certificates reloaded\n";
                            tlsOptions.ReportCertificateExpiry();
                        } catch (const std::exception& error) {
                            std::cerr << "TLS reload failed, keeping the current certificates: "
                                << error.what() << "\n";
                        }
                    }
                }
            }
    #endif
            loop.Loop();
        return 0;
        };
        if (!tls) {
            return serve.template operator()<TPoller::TSocket>(
                [&](const NNet::TAddress& addr) { return TPoller::TSocket(addr, loop.Poller()); },
                [](TPoller::TSocket&& listener) { return std::move(listener); }, {}, {}, {});
        }
        using TTlsSocket = NNet::TRetirableSslSocket<TPoller::TSocket>;
        std::shared_ptr<NNet::TSslContext> clientContext, serverContext, clientListenContext;
        try {
            const auto log = [](const char* message) { std::cerr << message << "\n"; };
            clientContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsClient(
                tlsOptions.Ca.c_str(), tlsOptions.Cert.c_str(), tlsOptions.Key.c_str(), log));
            serverContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsServer(
                tlsOptions.Cert.c_str(), tlsOptions.Key.c_str(), tlsOptions.Ca.c_str(), log));
            tlsOptions.ApplyCrl(clientContext->Ctx);
            tlsOptions.ApplyCrl(serverContext->Ctx);
            if (!clientListen.empty()) {
                // Same certificate and key, a different CA for the clients.
                clientListenContext = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsServer(
                    (clientTlsCert.empty() ? tlsOptions.Cert : clientTlsCert).c_str(),
                    (clientTlsKey.empty() ? tlsOptions.Key : clientTlsKey).c_str(), clientTlsCa.c_str(), log));
                tlsOptions.ApplyCrl(clientListenContext->Ctx);
            }
        } catch (const std::exception& error) {
            std::cerr << "Cannot set up TLS: " << error.what() << "\n"; return 1;
        }
        return serve.template operator()<TTlsSocket>(
            [&](const NNet::TAddress& addr) {
                return TTlsSocket(TPoller::TSocket(addr, loop.Poller()), *clientContext);
            },
            [&](TPoller::TSocket&& listener) { return TTlsSocket(std::move(listener), *serverContext); },
            NPeerIdentity::MakeResolver<TTlsSocket>(tlsPolicy),
            // SIGHUP: load the certificate, key and CA files again. New
            // connections use them; established ones keep their contexts. Both
            // contexts are built before either is replaced, so a bad file
            // changes nothing.
            [&] {
                const auto log = [](const char* message) { std::cerr << message << "\n"; };
                auto freshClient = NNet::TSslContext::MutualTlsClient(
                    tlsOptions.Ca.c_str(), tlsOptions.Cert.c_str(), tlsOptions.Key.c_str(), log);
                auto freshServer = NNet::TSslContext::MutualTlsServer(
                    tlsOptions.Cert.c_str(), tlsOptions.Key.c_str(), tlsOptions.Ca.c_str(), log);
                tlsOptions.ApplyCrl(freshClient.Ctx);
                tlsOptions.ApplyCrl(freshServer.Ctx);
                std::optional<NNet::TSslContext> freshClientListen;
                if (clientListenContext) {
                    freshClientListen.emplace(NNet::TSslContext::MutualTlsServer(
                        (clientTlsCert.empty() ? tlsOptions.Cert : clientTlsCert).c_str(),
                        (clientTlsKey.empty() ? tlsOptions.Key : clientTlsKey).c_str(), clientTlsCa.c_str(), log));
                    tlsOptions.ApplyCrl(freshClientListen->Ctx);
                }
                std::swap(clientContext->Ctx, freshClient.Ctx);
                std::swap(serverContext->Ctx, freshServer.Ctx);
                if (freshClientListen) std::swap(clientListenContext->Ctx, freshClientListen->Ctx);
            },
            clientListenContext
                ? std::function<TTlsSocket(TPoller::TSocket&&)>([&](TPoller::TSocket&& listener) {
                      return TTlsSocket(std::move(listener), *clientListenContext);
                  })
                : std::function<TTlsSocket(TPoller::TSocket&&)>());
    } else {
        NNet::TAddress addr{hosts[0].Address, hosts[0].Port};
        if (tls) {
            using TTlsSocket = NNet::TRetirableSslSocket<TPoller::TSocket>;
            std::shared_ptr<NNet::TSslContext> context;
            try {
                context = std::make_shared<NNet::TSslContext>(NNet::TSslContext::MutualTlsClient(
                    tlsOptions.Ca.c_str(), tlsOptions.Cert.c_str(), tlsOptions.Key.c_str(),
                    [](const char* message) { std::cerr << message << "\n"; }));
                tlsOptions.ApplyCrl(context->Ctx);
            } catch (const std::exception& error) {
                std::cerr << "Cannot set up TLS: " << error.what() << "\n"; return 1;
            }
            auto h = Client<TPoller, TTlsSocket>(loop.Poller(),
                TTlsSocket(TPoller::TSocket(addr, loop.Poller()), *context),
                [&](TTlsSocket& connected) {
                    tlsOptions.VerifyServerNode(connected.GetPeerCertificate().get(), tlsPolicy);
                });
            while (!h.done()) loop.Step();
            try { h.await_resume(); }
            catch (const std::exception& error) { std::cerr << "TLS client: " << error.what() << "\n"; return 1; }
            return 0;
        }
        NNet::TSocket socket(std::move(addr), loop.Poller());

        auto h = Client(loop.Poller(), std::move(socket));
        while (!h.done()) {
            loop.Step();
        }
    }
    return 0;
}

