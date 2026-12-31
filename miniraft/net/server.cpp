#include <iterator>
#include <system_error>
#include <unistd.h>
#include <fcntl.h>
#include <fstream>
#include <chrono>
#include <coroutine>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <vector>
#include <miniraft/raft.h>
#include <miniraft/messages.h>

#include "server.h"

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::InboundConnection(
        TSocket socket, std::shared_ptr<void> connectionReservation, bool clientOnly) {
    TTaskGuard taskGuard(*this);
    (void)connectionReservation;
    std::shared_ptr<TNode<TSocket>> client;
    try {
        // Destroyed on the poller thread even when the worker drops its last
        // reference (TNodeGraveyard).
        client = std::shared_ptr<TNode<TSocket>>(
            new TNode<TSocket>("client", std::move(socket), TimeSource),
            [graveyard = Graveyard](TNode<TSocket>* node) { graveyard->Retire(node); });
        client->MarkResponseReaderStarted();
        struct TReaderGuard {
            std::shared_ptr<TNode<TSocket>> Node;
            ~TReaderGuard() { Node->MarkResponseReaderStopped(); }
        } readerGuard{client};
        Nodes.insert(client);
        InboundLastActivity.emplace(client, CurrentTime());
        bool peerIdentityResolved = false;
        std::optional<uint32_t> authenticatedPeerId;
        auto jobs = std::make_shared<TConnectionJobs>();
        while (true) {
            co_await TJobSlotAwaiter{this, jobs.get()};
            if (client->IsRetired()) break;
            // Decided once the header is in, before the body is reserved: a TLS
            // connection has finished its handshake by then.
            auto untrusted = [&] {
                if (clientOnly) return true;
                if (!ResolvePeerIdentity) return false;
                if (!peerIdentityResolved) {
                    authenticatedPeerId = (*ResolvePeerIdentity)(client->Sock());
                    peerIdentityResolved = true;
                }
                return !authenticatedPeerId;
            };
            auto mes = co_await TMessageReader(client->Sock(), {}, InboundMessageBudget,
                std::function<bool()>(untrusted)).Read();
            // A shut down socket can still deliver what it had buffered.
            if (client->IsRetired()) break;
            InboundLastActivity[client] = CurrentTime();
            if (authenticatedPeerId) AuthenticatedInbound.insert(client);
            if (clientOnly) {
                const auto messageType = EMessageType(mes->Type);
                // An allowlist: anything but a client request is peer traffic.
                if (messageType != EMessageType::COMMAND_REQUEST &&
                    messageType != EMessageType::IDEMPOTENT_COMMAND_REQUEST)
                    throw TMessageError("Peer message on the client listener");
            } else if (ResolvePeerIdentity && !peerIdentityResolved) {
                authenticatedPeerId = (*ResolvePeerIdentity)(client->Sock());
                peerIdentityResolved = true;
            }
            if (PeersOnly && !clientOnly && !authenticatedPeerId)
                throw TMessageError("Connection is not a peer on the peer-only listener");
            if (ResolvePeerIdentity && !clientOnly) {
                const auto messageType = EMessageType(mes->Type);
                if (messageType == EMessageType::PEER_CAPABILITIES_REQUEST && !authenticatedPeerId)
                    throw TMessageError("Unauthenticated peer capability request");
                if (mes.IsEx() && (!authenticatedPeerId ||
                        mes.template Cast<TMessageEx>()->Src != *authenticatedPeerId))
                    throw TMessageError("Peer message source does not match authenticated identity");
            }
            const auto now = CurrentTime();
            bool handledCapabilities = false;
            // Capability negotiation changes transport state and stays on the
            // poller. Raft and application callbacks below run on the worker.
            if (auto maybeCapabilities = mes.template Maybe<TPeerCapabilitiesRequest>()) {
                auto request = maybeCapabilities.Cast();
                if (!request->ConnectionId || !request->MinVersion ||
                    request->MinVersion > request->MaxVersion)
                    throw TMessageError("Invalid peer capability request");
                const bool compatible = request->MinVersion <= TPeerCapabilitiesRequest::CurrentVersion &&
                    request->MaxVersion >= TPeerCapabilitiesRequest::CurrentVersion;
                auto response = NewHoldedMessage<TPeerCapabilitiesResponse>();
                response->Version = compatible ? TPeerCapabilitiesRequest::CurrentVersion : 0;
                response->Features = compatible
                    ? request->Features & (TPeerCapabilitiesRequest::ExtendedForwarding |
                        TPeerCapabilitiesRequest::SessionizedForwarding |
                        TPeerCapabilitiesRequest::SnapshotTransferManifest |
                        TPeerCapabilitiesRequest::SnapshotTransferResume |
                        TPeerCapabilitiesRequest::SnapshotTransferWindow) : 0;
                if (compatible && Raft->SupportsDurableSnapshotTransferResume() &&
                    (request->Features & TPeerCapabilitiesRequest::SnapshotTransferDurableResume))
                    response->Features |= TPeerCapabilitiesRequest::SnapshotTransferDurableResume;
                if (compatible && Raft->SupportsLargeSnapshots() &&
                    (request->Features & TPeerCapabilitiesRequest::SnapshotTransferLarge))
                    response->Features |= TPeerCapabilitiesRequest::SnapshotTransferLarge;
                response->ConnectionId = request->ConnectionId;
                NNet::TLogLine() << "Answered capability probe for connection " << request->ConnectionId
                    << ", at " << std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now().time_since_epoch()).count() << " ms monotonic\n";
                client->Send(std::move(response));
                handledCapabilities = true;
            }

            auto processTick = [this, now] {
                Raft->ProcessTimeout(now);
                RequestProcessor->CheckStateChange();
                ApplyCommitted();
                RequestProcessor->ProcessWaiting();
                return Raft->HasStagedEntries();
            };
            bool staged = false;
            if (handledCapabilities) {
                staged = co_await RunOnRaftWorker(processTick);
            } else {
                // Command requests need nothing from their job before the next
                // message is read. Without retirement a later failure could not
                // close the connection, so such sockets wait for every job.
                const auto type = EMessageType(mes->Type);
                const bool pipelined = client->SupportsRetirement() &&
                    (type == EMessageType::COMMAND_REQUEST ||
                     type == EMessageType::IDEMPOTENT_COMMAND_REQUEST ||
                     type == EMessageType::FORWARDED_COMMAND_REQUEST ||
                     type == EMessageType::SESSION_FORWARDED_COMMAND_REQUEST);
                const uint64_t bytes = mes->Len;
                // EForwarded is a field of the message, so it only exempts a
                // request from the admin authorizer when the connection
                // authenticated as a configured peer. Without a resolver no
                // connection can claim that, and the authorizer judges it.
                const bool trustedPeer = !clientOnly && ResolvePeerIdentity && authenticatedPeerId &&
                    PeerNodes.contains(*authenticatedPeerId);
                const auto messageKind = EMessageType(mes->Type);
                const bool forwardedKind =
                    messageKind == EMessageType::FORWARDED_COMMAND_REQUEST ||
                    messageKind == EMessageType::FORWARDED_COMMAND_RESPONSE ||
                    messageKind == EMessageType::SESSION_FORWARDED_COMMAND_REQUEST ||
                    messageKind == EMessageType::SESSION_FORWARDED_COMMAND_RESPONSE;
                // Forwarding is a peer protocol. With a resolver, only a
                // configured peer may use it.
                if (ResolvePeerIdentity && forwardedKind && !trustedPeer)
                    throw TMessageError("Forwarded message from a connection that is not a configured peer");
                // The envelopes carry the command flags, so a membership
                // request in one needs the same authorization as a direct one.
                if (forwardedKind && !trustedPeer) {
                    uint32_t forwardedFlags = 0;
                    if (auto maybe = mes.template Maybe<TForwardedCommandRequest>())
                        forwardedFlags = maybe.Cast()->Flags;
                    else if (auto maybe = mes.template Maybe<TSessionForwardedCommandRequest>())
                        forwardedFlags = maybe.Cast()->Flags;
                    if ((forwardedFlags & (TCommandRequest::EMembership | TCommandRequest::ELeadershipTransfer)) &&
                            !(MembershipAdminAuthorizer && client->SocketSatisfies(MembershipAdminAuthorizer)))
                        throw TMessageError("Forwarded membership request from an unauthorized connection");
                }
                auto job = [this, request = std::move(mes), client, jobs,
                        now, processTick = std::move(processTick), trustedPeer]() mutable {
                    if (jobs->Failed) return false;
                    try {
                        if (auto maybe = request.template Maybe<TSessionForwardedCommandRequest>()) {
                            RequestProcessor->OnSessionForwardedCommandRequest(
                                std::move(maybe.Cast()), client);
                        } else if (auto maybe = request.template Maybe<TSessionForwardedCommandResponse>()) {
                            RequestProcessor->OnSessionForwardedCommandResponse(
                                std::move(maybe.Cast()), client);
                        } else if (auto maybe = request.template Maybe<TForwardedCommandRequest>()) {
                            RequestProcessor->OnForwardedCommandRequest(std::move(maybe.Cast()), client);
                        } else if (auto maybe = request.template Maybe<TForwardedCommandResponse>()) {
                            RequestProcessor->OnForwardedCommandResponse(std::move(maybe.Cast()), client);
                        } else if (auto maybe = request.template Maybe<TIdempotentCommandRequest>()) {
                            RequestProcessor->OnIdempotentCommandRequest(
                                std::move(maybe.Cast()), client);
                        } else if (auto maybe = request.template Maybe<TCommandRequest>()) {
                            auto command = std::move(maybe.Cast());
                            const bool admin = (command->Flags &
                                    (TCommandRequest::EMembership | TCommandRequest::ELeadershipTransfer)) &&
                                !((command->Flags & TCommandRequest::EForwarded) && trustedPeer);
                            if (admin && !(MembershipAdminAuthorizer &&
                                    client->SocketSatisfies(MembershipAdminAuthorizer))) {
                                static constexpr std::string_view reason = "membership requests are not authorized";
                                auto reply = NewHoldedMessage<TCommandResponse>(sizeof(TCommandResponse) + reason.size());
                                reply->Cookie = command->Cookie;
                                reply->ErrorCode = TCommandResponse::Unsupported;
                                memcpy(reply->Data, reason.data(), reason.size());
                                client->Send(std::move(reply));
                            } else {
                                RequestProcessor->OnCommandRequest(std::move(command), client);
                            }
                        } else if (auto maybe = request.template Maybe<TCommandResponse>()) {
                            RequestProcessor->OnCommandResponse(std::move(maybe.Cast()), client);
                        } else {
                            Raft->Process(now, std::move(request), client);
                        }
                        return processTick();
                    } catch (...) {
                        jobs->Failed = true;
                        throw;
                    }
                };
                if (pipelined) {
                    auto result = co_await SubmitToRaftWorker(std::move(job));
                    ++jobs->Count;
                    jobs->Bytes += bytes;
                    ++PipelinedJobs;
                    FinishPipelinedJob(std::move(result), client, jobs, bytes);
                    continue;
                }
                staged = co_await RunOnRaftWorker(std::move(job));
            }
            if (staged) ScheduleFlush();
            ReconcilePeerReaders();
            DrainNodes();
        }
    } catch (const std::exception & ex) {
        std::cerr << "Exception: " << ex.what() << "\n";
    }
    InboundLastActivity.erase(client);
    AuthenticatedInbound.erase(client);
    EvictingInbound.erase(client);
    Nodes.erase(client);
    try {
        co_await RunOnRaftWorker([this, client] { RequestProcessor->CleanUp(client); });
    } catch (const std::exception& ex) {
        std::cerr << "Request cleanup exception: " << ex.what() << "\n";
    }
    if (client && client->IsRetired()) {
        client->Drain();
        if (!client->RetirementComplete()) RetiredPeerNodes.insert(client);
    }
    co_return;
}

template<typename TSocket>
void TRaftServer<TSocket>::Serve() {
    if (Serving) throw std::logic_error("Raft server is already serving");
    if (Stopping) throw std::logic_error("A stopped Raft server cannot be restarted");
    Serving = true;
    try {
        ReconcilePeerReaders();
    } catch (...) {
        // Allow the caller to retry startup if a response reader could not
        // be launched. Reconciliation rolls back that reader's reservation.
        Serving = false;
        throw;
    }
    Idle();
    if (Raft->GetState()->PublishesAsynchronously()) {
        DurableCompletions = std::make_shared<std::atomic<uint64_t>>(0);
        // Its own eventfd: the worker completion resumes waiters in order,
        // so a long-lived waiter there would hold up worker jobs.
        DurabilityCompletion = CreateCompletion(Poller);
        Raft->GetState()->SetCompletionCallback(
            [completions = DurableCompletions, completion = DurabilityCompletion](uint64_t) {
                completions->fetch_add(1, std::memory_order_release);
#ifdef __linux__
                if (completion) completion->Signal();
#else
                (void)completion;
#endif
            });
        FollowDurability();
    }
    InboundServe(&Socket, false);
    if (ClientSocket) InboundServe(&*ClientSocket, true);
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::FollowDurability() {
    TTaskGuard taskGuard(*this);
    uint64_t seen = 0;
    while (!Stopping) {
        const auto ready = [this, &seen] {
            return Stopping || DurableCompletions->load(std::memory_order_acquire) != seen;
        };
        bool notified = false;
#ifdef __linux__
        if constexpr (SupportsCompletionEvents) {
            co_await TWorkerCompletion::TAwaiter(DurabilityCompletion, ready);
            notified = true;
        }
#endif
        while (!notified && !ready())
            co_await Poller.Sleep(std::chrono::milliseconds(1));
        if (Stopping) break;
        seen = DurableCompletions->load(std::memory_order_acquire);
        try {
            const auto now = CurrentTime();
            const bool staged = co_await RunOnRaftWorker([this, now] {
                // A candidate whose election term just became durable can win
                // now (a sole voter has no votes to wait for), so it gets a
                // tick rather than waiting for the timer. Others only release:
                // a tick per completion slows a busy leader.
                if (Raft->CurrentStateName() == EState::CANDIDATE) Raft->ProcessTimeout(now);
                else Raft->ReleaseDurableMessages();
                RequestProcessor->CheckStateChange();
                ApplyCommitted();
                RequestProcessor->ProcessWaiting();
                return Raft->HasStagedEntries();
            });
            if (staged) ScheduleFlush();
            DrainNodes();
        } catch (const std::exception& ex) {
            // The next completion or tick retries.
            std::cerr << "Durable completion: " << ex.what() << "\n";
        }
    }
    co_return;
}

template<typename TSocket>
void TRaftServer<TSocket>::RequestStop() {
    if (Stopping) return;
#ifdef __linux__
    // ReceiveLocal waiters see Stopping and give up.
    struct TWakeLocal {
        TCompletionPointer& Completion;
        ~TWakeLocal() { if (Completion) Completion->Signal(); }
    } wakeLocal{LocalCompletion};
#endif
    if (!Serving) {
        Stopping = true;
        return;
    }
    if constexpr (requires(TSocket& socket, NNet::TTime deadline) {
            socket.Accept(deadline);
            socket.Close();
        }) {
        const auto validateRetirement = [](const auto& nodes) {
            for (const auto& node : nodes) {
                if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node)) {
                    if (!realNode->IsRetired() && !realNode->SupportsRetirement())
                        throw std::logic_error("A live server connection cannot be safely retired");
                }
            }
        };
        validateRetirement(Nodes);
        validateRetirement(RetiredPeerNodes);

        Stopping = true;
#ifdef __linux__
        if (DurabilityCompletion) DurabilityCompletion->Signal();  // Wakes FollowDurability.
#endif
        Socket.Close();
        if (ClientSocket) ClientSocket->Close();
        for (const auto& node : Nodes)
            if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node))
                realNode->Retire();
        for (const auto& node : RetiredPeerNodes)
            if (!node->IsRetired()) node->Retire();
    } else {
        throw std::logic_error("Server listener does not support cancellable accept and close");
    }
}

template<typename TSocket>
bool TRaftServer<TSocket>::HasPendingRetirement() const {
    for (const auto& node : Nodes) {
        if (auto realNode = std::dynamic_pointer_cast<TNode<TSocket>>(node))
            if (realNode->IsRetired() && !realNode->RetirementComplete()) return true;
    }
    for (const auto& node : RetiredPeerNodes)
        if (!node->RetirementComplete()) return true;
    return false;
}

template<typename TSocket>
NNet::TValueTask<TSocket> TRaftServer<TSocket>::AcceptWithDeadline(TSocket& listener) {
    if constexpr (requires(TSocket& socket, NNet::TTime deadline) { socket.Accept(deadline); }) {
        co_return co_await listener.Accept(NNet::TClock::now() + AcceptPollInterval);
    } else {
        co_return co_await listener.Accept();
    }
}

template<typename TSocket>
void TRaftServer<TSocket>::RegisterPeerTargetImpl(
        uint32_t id, std::shared_ptr<TNode<TSocket>> node, bool stageLearner) {
    WaitForPriorRaftWork();
    typename TRaftServer<TSocket>::TSerializedAccessGuard lock(*this);
    if (Stopping) throw std::logic_error("Cannot register peers on a stopped Raft server");
    if (!node || node->IsRetired()) throw std::invalid_argument("Invalid peer target endpoint");
    ValidatePeerIdentity(id, node);
    // A voter of the recovered configuration that the peer list given at
    // startup lacked was registered as a stand-in that is not a network node
    // (kv's TUnreachableNode). The committed membership target's endpoint
    // takes its place in Raft and request routing.
    if (!PeerNodes.contains(id)) {
        auto standIn = RequestProcessor->PeerEndpoint(id);
        if (standIn && !std::dynamic_pointer_cast<TNode<TSocket>>(standIn)) {
            const auto address = node->AddressText();
            ReplaceStandInPeerTarget(id, std::move(node), std::move(standIn));
            std::cerr << "Membership: peer " << id << " registered at " << address
                      << " in place of its unreachable stand-in\n";
            return;
        }
    }
    auto [peer, insertedPeer] = PeerNodes.emplace(id, node);
    if (!insertedPeer) throw std::invalid_argument("Duplicate network peer ID");

    bool insertedNode = false;
    bool insertedRequestPeer = false;
    bool attachedQueueBudget = false;
    try {
        attachedQueueBudget = node->AttachQueueBudget(OutboundQueueBudget);
        insertedNode = Nodes.insert(node).second;
        if (!insertedNode) throw std::invalid_argument("Peer endpoint is already registered");
        RequestProcessor->AddPeerEndpoint(id, node);
        insertedRequestPeer = true;
        if (stageLearner) Raft->AddLearnerTarget(id, node);
        else Raft->RegisterPeerTarget(id, node);
    } catch (...) {
        if (insertedRequestPeer) RequestProcessor->RemovePeerEndpoint(id, node);
        if (insertedNode) Nodes.erase(node);
        if (attachedQueueBudget) node->DetachQueueBudget(OutboundQueueBudget);
        PeerNodes.erase(peer);
        throw;
    }
    BindPeerIdentity(id, node);
    // Routing and Raft target registration is already committed. A reader
    // launch failure must not report this operation as failed; Idle retries
    // readers whose reservation was rolled back by reconciliation.
    ReconcilePeerReadersBestEffort();
}

template<typename TSocket>
void TRaftServer<TSocket>::ReplaceStandInPeerTarget(
        uint32_t id, std::shared_ptr<TNode<TSocket>> node, std::shared_ptr<INode> standIn) {
    // Called from RegisterPeerTargetImpl with the serialized access held.
    auto [peer, insertedPeer] = PeerNodes.emplace(id, node);
    if (!insertedPeer) throw std::invalid_argument("Duplicate network peer ID");
    bool insertedNode = false;
    bool attachedQueueBudget = false;
    bool replacedRequestPeer = false;
    try {
        attachedQueueBudget = node->AttachQueueBudget(OutboundQueueBudget);
        insertedNode = Nodes.insert(node).second;
        if (!insertedNode) throw std::invalid_argument("Peer endpoint is already registered");
        if (!RequestProcessor->ReplacePeerEndpoint(id, standIn, node))
            throw std::logic_error("Request-routing peer endpoint is out of sync");
        replacedRequestPeer = true;
        Raft->ReplacePeerTarget(id, node);
    } catch (...) {
        if (replacedRequestPeer) RequestProcessor->ReplacePeerEndpoint(id, node, standIn);
        if (insertedNode) Nodes.erase(node);
        if (attachedQueueBudget) node->DetachQueueBudget(OutboundQueueBudget);
        PeerNodes.erase(peer);
        throw;
    }
    Nodes.erase(standIn);
    BindPeerIdentity(id, node);
    ReconcilePeerReadersBestEffort();
}

template<typename TSocket>
void TRaftServer<TSocket>::RegisterPeerTarget(uint32_t id, std::shared_ptr<TNode<TSocket>> node) {
    RegisterPeerTargetImpl(id, std::move(node), false);
}

template<typename TSocket>
std::shared_ptr<TNode<TSocket>> TRaftServer<TSocket>::ReplacePeerTarget(
        uint32_t id, std::shared_ptr<TNode<TSocket>> node) {
    WaitForPriorRaftWork();
    typename TRaftServer<TSocket>::TSerializedAccessGuard lock(*this);
    if (!node || node->IsRetired()) throw std::invalid_argument("Invalid replacement peer endpoint");
    auto peer = PeerNodes.find(id);
    if (peer == PeerNodes.end()) throw std::invalid_argument("Unknown network peer target");
    auto previous = peer->second;
    if (previous == node) throw std::invalid_argument("Peer endpoint is already registered");
    ValidatePeerIdentity(id, node);

    const bool readerStarted = PeerResponseReaders.contains(id);
    if (readerStarted && !previous->SupportsRetirement())
        throw std::logic_error("Socket type does not support safe response-reader retirement");
    if (Nodes.contains(node)) throw std::invalid_argument("Peer endpoint is already registered");

    // Prepare every allocating server-side update before changing the live
    // routing maps. This also retains the old node until its reader unwinds.
    auto nodes = Nodes;
    nodes.erase(previous);
    if (!nodes.insert(node).second) throw std::invalid_argument("Peer endpoint is already registered");
    auto peerNodes = PeerNodes;
    peerNodes.at(id) = node;
    auto retiredPeerNodes = RetiredPeerNodes;
    if (readerStarted) retiredPeerNodes.insert(previous);

    const bool attachedQueueBudget = node->AttachQueueBudget(OutboundQueueBudget);
    if (!RequestProcessor->ReplacePeerEndpoint(id, previous, node)) {
        if (attachedQueueBudget) node->DetachQueueBudget(OutboundQueueBudget);
        throw std::logic_error("Request-routing peer endpoint is out of sync");
    }
    try {
        Raft->ReplacePeerTarget(id, node);
    } catch (...) {
        RequestProcessor->ReplacePeerEndpoint(id, node, previous);
        if (attachedQueueBudget) node->DetachQueueBudget(OutboundQueueBudget);
        throw;
    }

    BindPeerIdentity(id, node);
    Nodes.swap(nodes);
    PeerNodes.swap(peerNodes);
    RetiredPeerNodes.swap(retiredPeerNodes);
    PeerResponseReaders.erase(id);
    previous->DetachQueueBudget(OutboundQueueBudget);
    if (readerStarted) previous->Retire();
    RequestProcessor->OnPeerDisconnected(previous);
    // The replacement is already visible to Raft and request routing. Leave
    // an unstarted reader eligible for the next periodic reconciliation.
    ReconcilePeerReadersBestEffort();
    return previous;
}

template<typename TSocket>
void TRaftServer<TSocket>::AddLearnerTarget(uint32_t id, std::shared_ptr<TNode<TSocket>> node) {
    RegisterPeerTargetImpl(id, std::move(node), true);
}

template<typename TSocket>
std::shared_ptr<TNode<TSocket>> TRaftServer<TSocket>::UnregisterPeerTargetImpl(
        uint32_t id, bool requireLeader) {
    WaitForPriorRaftWork();
    typename TRaftServer<TSocket>::TSerializedAccessGuard lock(*this);
    auto peer = PeerNodes.find(id);
    if (peer == PeerNodes.end()) throw std::invalid_argument("Unknown network peer target");
    auto endpoint = peer->second;
    const bool readerStarted = PeerResponseReaders.contains(id);
    if (readerStarted && !endpoint->SupportsRetirement())
        throw std::logic_error("Socket type does not support safe response-reader retirement");
    bool trackedForRetirement = false;
    if (readerStarted) trackedForRetirement = RetiredPeerNodes.insert(endpoint).second;
    try {
        if (requireLeader) Raft->RemoveLearnerTarget(id);
        else Raft->UnregisterPeerTarget(id);
    } catch (...) {
        if (trackedForRetirement) RetiredPeerNodes.erase(endpoint);
        throw;
    }
    PeerResponseReaders.erase(id);
    RequestProcessor->RemovePeerEndpoint(id, endpoint);
    Nodes.erase(endpoint);
    PeerNodes.erase(peer);
    // A peer registered again later is looked at afresh by the membership follower.
    AppliedEndpointText.erase(id);
    FailedEndpointText.erase(id);
    endpoint->DetachQueueBudget(OutboundQueueBudget);
    if (readerStarted) endpoint->Retire();
    RequestProcessor->OnPeerDisconnected(endpoint);
    return endpoint;
}

template<typename TSocket>
std::shared_ptr<TNode<TSocket>> TRaftServer<TSocket>::UnregisterPeerTarget(uint32_t id) {
    return UnregisterPeerTargetImpl(id, false);
}

template<typename TSocket>
std::shared_ptr<TNode<TSocket>> TRaftServer<TSocket>::RemoveLearnerTarget(uint32_t id) {
    return UnregisterPeerTargetImpl(id, true);
}

template<typename TSocket>
void TRaftServer<TSocket>::ReconcilePeerReaders() {
    if (!Serving || Stopping) return;
    NNet::TDetail::ReconcilePeerResponseReaders(PeerNodes, PeerResponseReaders,
        [this](uint32_t, const auto& node) {
            // Learners need replies to prove catch-up before promotion.
            node->MarkResponseReaderStarted();
            try {
                OutboundServe(node);
            } catch (...) {
                node->MarkResponseReaderStopped();
                throw;
            }
        });
}

template<typename TSocket>
void TRaftServer<TSocket>::ReconcilePeerReadersBestEffort() noexcept {
    if (NNet::TDetail::TryPeerResponseReaderReconciliation(
            [this] { ReconcilePeerReaders(); }))
        return;
    std::cerr << "Peer response reader reconciliation failed; retrying on the next Raft tick\n";
}

template<typename TSocket>
void TRaftServer<TSocket>::DrainNodes() {
    // Release finished worker jobs here, on the poller thread: their captured
    // nodes close sockets and update the poller when destroyed.
    RaftWorker.ReleaseFinishedJobs();
    Graveyard->Release();
    for (const auto& node : Nodes) {
        node->Drain();
    }
    for (auto it = RetiredPeerNodes.begin(); it != RetiredPeerNodes.end();) {
        (*it)->Drain();
        if ((*it)->RetirementComplete()) it = RetiredPeerNodes.erase(it);
        else ++it;
    }
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::OutboundServe(std::shared_ptr<TNode<TSocket>> node) {
    TTaskGuard taskGuard(*this);
    struct TReaderGuard {
        std::shared_ptr<TNode<TSocket>> Node;
        ~TReaderGuard() { Node->MarkResponseReaderStopped(); }
    } readerGuard{node};
    // read forwarded replies
    while (!node->IsRetired()) {
        bool error = false;
        const bool wasConnected = node->IsConnected();
        const auto generation = node->GetConnectionGeneration();
        const auto connectedAt = node->GetConnectedAt();
        try {
            if (!node->IsConnected()) {
                throw std::runtime_error("Not connected");
            }
            auto mes = co_await TMessageReader(node->Sock(), {}, InboundMessageBudget).Read();
            if (auto maybeCapabilities = mes.template Maybe<TPeerCapabilitiesResponse>()) {
                if (!node->CompleteCapabilityNegotiation(
                        maybeCapabilities.Cast(), generation))
                    throw TMessageError("Invalid peer capability response");
                DrainNodes();
            } else if (auto maybeSessionForwardedResponse = mes.template Maybe<TSessionForwardedCommandResponse>()) {
                co_await RunOnRaftWorker([this, response = std::move(maybeSessionForwardedResponse.Cast()),
                        node]() mutable {
                    RequestProcessor->OnSessionForwardedCommandResponse(std::move(response), node);
                });
                DrainNodes();
            } else if (auto maybeForwardedResponse = mes.template Maybe<TForwardedCommandResponse>()) {
                co_await RunOnRaftWorker([this, response = std::move(maybeForwardedResponse.Cast()),
                        node]() mutable {
                    RequestProcessor->OnForwardedCommandResponse(std::move(response), node);
                });
                DrainNodes();
            } else if (auto maybeCommandResponse = mes.template Maybe<TCommandResponse>()) {
                co_await RunOnRaftWorker([this, response = std::move(maybeCommandResponse.Cast()),
                        node]() mutable {
                    RequestProcessor->OnCommandResponse(std::move(response), node);
                });
                DrainNodes();
            } else {
                std::cerr << "Wrong message type: " << mes->Type << std::endl;
            }
        } catch (const std::exception& ex) {
            // wait for reconnection
            std::cerr << "Exception: " << ex.what() << std::endl;
            error = true;
        }
        if (error) {
            if (node->IsRetired()) break;
            // A reader that ends here is never restarted, so report failures in
            // its recovery steps and carry on.
            try {
                if (wasConnected && node->IsCapabilityNegotiating())
                    node->FailCapabilityNegotiation(generation);
                co_await RunOnRaftWorker([this, node] { RequestProcessor->OnPeerDisconnected(node); });
            } catch (const std::exception& ex) {
                std::cerr << "Peer disconnect: " << ex.what() << "\n";
            }
            try {
                if (wasConnected) node->Disconnect(generation);
                DrainNodes();
            } catch (const std::exception& ex) {
                std::cerr << "Peer reconnect: " << ex.what() << "\n";
            }
            // Wait up to a second, but read the next connection as soon as it
            // is up when this one lasted at least that long: its capability
            // probe reply would otherwise wait unread. A connection that
            // failed sooner (a proxy that accepts and closes for a down
            // server) waits the full second, so failures cannot spin.
            const auto now = std::chrono::steady_clock::now();
            const auto retryAt = now + std::chrono::milliseconds(1000);
            const bool wakeOnReconnect = !wasConnected ||
                now - connectedAt >= std::chrono::milliseconds(1000);
            if (!wakeOnReconnect) {
                co_await Poller.Sleep(std::chrono::milliseconds(1000));
            } else {
                while (!node->IsRetired() && std::chrono::steady_clock::now() < retryAt &&
                        !(node->IsConnected() && (!wasConnected || node->GetConnectionGeneration() != generation)))
                    co_await Poller.Sleep(std::chrono::milliseconds(10));
            }
            try {
                if (!node->IsRetired()) DrainNodes();
            } catch (const std::exception& ex) {
                std::cerr << "Peer reconnect: " << ex.what() << "\n";
            }
        }
    }
    if (node->IsRetired()) {
        co_await RunOnRaftWorker([this, node] { RequestProcessor->OnPeerDisconnected(node); });
        DrainNodes();
    }
    co_return;
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::FinishPipelinedJob(std::future<bool> result,
        std::shared_ptr<TNode<TSocket>> client, std::shared_ptr<TConnectionJobs> jobs,
        uint64_t bytes) {
    TTaskGuard taskGuard(*this);
    try {
        if (co_await AwaitRaftWorker(std::move(result))) ScheduleFlush();
        ReconcilePeerReaders();
        ScheduleDrain();
    } catch (const std::exception& ex) {
        std::cerr << "Exception: " << ex.what() << "\n";
        // Ends the pending read; the connection's task then cleans up.
        try {
            if (Nodes.contains(client)) client->Retire();
        } catch (const std::exception& retireError) {
            std::cerr << "Connection retirement: " << retireError.what() << "\n";
        }
    }
    --jobs->Count;
    jobs->Bytes -= bytes;
    --PipelinedJobs;
    // Last, because the reader may run until it ends.
    if (jobs->Reader && HasJobSlot(*jobs)) std::exchange(jobs->Reader, {}).resume();
    co_return;
}

template<typename TSocket>
bool TRaftServer<TSocket>::EvictLeastRecentlyActiveInbound() {
    auto victim = NNet::TDetail::LeastRecentlyActive(InboundLastActivity, CurrentTime(),
        InboundMessageBudget->EvictionMinimumIdle(), [this](const auto& client) {
            return client->SupportsRetirement() && !client->IsRetired() &&
                !AuthenticatedInbound.contains(client);
        });
    if (victim == InboundLastActivity.end()) return false;
    auto client = victim->first;
    InboundLastActivity.erase(victim);
    EvictingInbound.insert(client);
    client->Retire();
    return true;
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::InboundServe(TSocket* listener, bool clientOnly) {
    TTaskGuard taskGuard(*this);
    while (!Stopping) {
        bool failed = false;
        try {
            auto client = co_await AcceptWithDeadline(*listener);
            if (Stopping) break;
            auto connectionReservation = InboundMessageBudget->TryReserveConnection(EvictingInbound.size());
            // A full table would otherwise let connections that never finish a
            // message (one attacker, many sockets) lock out peers and clients.
            if (!connectionReservation && EvictLeastRecentlyActiveInbound())
                connectionReservation = InboundMessageBudget->TryReserveConnection(EvictingInbound.size());
            if (!connectionReservation) continue;
            NNet::TLogLine() << "Accepted\n";
            InboundConnection(std::move(client), std::move(connectionReservation), clientOnly);
        } catch (const std::system_error& ex) {
            if (Stopping) break;
            if (ex.code() == std::make_error_code(std::errc::timed_out)) continue;
            std::cerr << "Accept: " << ex.what() << "\n";
            failed = true;
        } catch (const std::exception& ex) {
            if (Stopping) break;
            std::cerr << "Accept: " << ex.what() << "\n";
            failed = true;
        }
        // Conditions such as descriptor exhaustion leave the listener readable,
        // so wait before trying again.
        if (failed) co_await Poller.Sleep(std::chrono::milliseconds(100));
    }
    co_return;
}

template<typename TSocket>
void TRaftServer<TSocket>::ApplyCommitted() {
    try {
        RequestProcessor->ProcessCommitted();
        LastApplicationWriteError.clear();
    } catch (const TApplicationWriteError& error) {
        // The entry stays unapplied and later ticks retry it, for example an
        // SQL write that found the database busy. Report each failure once.
        if (LastApplicationWriteError != error.what()) {
            LastApplicationWriteError = error.what();
            std::cerr << error.what() << "; retrying\n";
        }
    }
}

template<typename TSocket>
void TRaftServer<TSocket>::DebugPrint() {
    const TStateFields& state = *Raft->GetState();
    const TVolatileState& volatileState = *Raft->GetVolatileState();
    if (state == PersistentFields && volatileState == VolatileFields) {
        return;
    }
    NNet::TLogLine line;
    if (Raft->CurrentStateName() == EState::LEADER) {
        line << "Leader, "
            << "Term: " << state.CurrentTerm << ", "
            << "Index: " << state.LastLogIndex << ", "
            << "CommitIndex: " << volatileState.CommitIndex << ", ";
        line << "Delay: ";
        for (auto [id, index] : volatileState.MatchIndex) {
            line << id << ":" << (state.LastLogIndex - index) << " ";
        }
        line << "MatchIndex: ";
        for (auto [id, index] : volatileState.MatchIndex) {
            line << id << ":" << index << " ";
        }
        line << "NextIndex: ";
        for (auto [id, index] : volatileState.NextIndex) {
            line << id << ":" << index << " ";
        }
        line << "\n";
    } else if (Raft->CurrentStateName() == EState::CANDIDATE) {
        line << "Candidate, "
            << "Term: " << state.CurrentTerm << ", "
            << "Index: " << state.LastLogIndex << ", "
            << "CommitIndex: " << volatileState.CommitIndex << ", "
            << "\n";
    } else if (Raft->CurrentStateName() == EState::FOLLOWER) {
        line << "Follower, "
            << "Term: " << state.CurrentTerm << ", "
            << "Index: " << state.LastLogIndex << ", "
            << "CommitIndex: " << volatileState.CommitIndex << ", "
            << "\n";
    }
    PersistentFields = state;
    VolatileFields = volatileState;
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::FlushStagedEntries() {
    TTaskGuard taskGuard(*this);
    try {
        bool staged = false;
        do {
            FlushRequested = false;
            staged = co_await RunOnRaftWorker([this] {
                Raft->FlushLog();
                RequestProcessor->CheckStateChange();
                ApplyCommitted();
                RequestProcessor->ProcessWaiting();
                return Raft->HasStagedEntries();
            });
            DrainNodes();
        } while (staged || FlushRequested);
    } catch (const std::exception& ex) {
        // The next tick sees the staged entries and schedules another flush.
        std::cerr << "Log flush: " << ex.what() << "\n";
    }
    Flushing = false;
    co_return;
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::DeferredDrain() {
    TTaskGuard taskGuard(*this);
    // Resumed on the next loop step, after every job that completed in this one.
    co_await Poller.Yield();
    DrainScheduled = false;
    try {
        DrainNodes();
    } catch (const std::exception& ex) {
        std::cerr << "Drain: " << ex.what() << "\n";
    }
    co_return;
}

template<typename TSocket>
NNet::TVoidTask TRaftServer<TSocket>::Idle() {
    TTaskGuard taskGuard(*this);
    auto t0 = CurrentTime();
    auto dt = std::chrono::milliseconds(2000);
    // Heartbeats and elections are only acted on by a tick.
    const auto sleep = std::clamp(Raft->HeartbeatInterval() / 2,
        std::chrono::milliseconds(1), std::chrono::milliseconds(100));
    // A failure must not end this task: elections, heartbeats and request
    // expiry all depend on later ticks. Periodic Raft requests are regenerated
    // by their retry timers. Storage failures terminate the process instead;
    // a failed application write is logged and retried (ApplyCommitted).
    while (!Stopping) {
        try {
            const auto now = CurrentTime();
            NNet::TDetail::ExpireIdleConnections(
                InboundLastActivity, now, InboundMessageBudget->ConnectionIdleTimeout(),
                [](const auto& client) {
                    if (!client->SupportsRetirement()) return false;
                    client->Retire();
                    return true;
                });
            std::vector<std::shared_ptr<INode>> disconnectedPeers;
            for (const auto& [_, node] : PeerNodes) {
                if (node->ExpireCapabilityNegotiation(now, CapabilityNegotiationTimeout,
                        KnownPeerLegacyFallback))
                    disconnectedPeers.push_back(node);
            }
            std::vector<uint32_t> silentVoters;
            std::optional<uint32_t> deafLeader;
            const bool staged = co_await RunOnRaftWorker([this, now, &silentVoters, &deafLeader,
                    disconnectedPeers = std::move(disconnectedPeers)] {
                for (const auto& peer : disconnectedPeers)
                    RequestProcessor->OnPeerDisconnected(peer);
                Raft->ProcessTimeout(now);
                RequestProcessor->CheckStateChange();
                ApplyCommitted();
                RequestProcessor->ProcessWaiting();
                if (PeerSilenceTimeout.count() > 0) {
                    silentVoters = Raft->SilentVoters(now, PeerSilenceTimeout);
                    deafLeader = Raft->LeaderMissingAnswers(now, PeerSilenceTimeout);
                }
                return Raft->HasStagedEntries();
            });
            // Covers entries appended outside a connection's job.
            if (staged) ScheduleFlush();
            // A connection that has been up for less than the timeout may be
            // the replacement: give it the whole time to bring an answer, and
            // the whole time again after its capability probe times out. A
            // probe in flight is its own liveness test.
            auto reset = [&](uint32_t id, bool toLeader) {
                const auto peer = PeerNodes.find(id);
                if (peer == PeerNodes.end() || !peer->second->IsConnected() ||
                    peer->second->IsCapabilityNegotiating() ||
                    std::chrono::steady_clock::now() - peer->second->SilenceGraceStart() < PeerSilenceTimeout)
                    return;
                peer->second->ResetSilentConnection(PeerSilenceTimeout, toLeader);
            };
            for (const auto id : silentVoters) reset(id, false);
            if (deafLeader) reset(*deafLeader, true);
        } catch (const std::exception& ex) {
            std::cerr << "Raft tick: " << ex.what() << "\n";
        }
        if (MembershipEndpointFactory) {
            try {
                co_await FollowMembershipTarget(CurrentTime());
            } catch (const std::exception& ex) {
                std::cerr << "Membership target: " << ex.what() << "\n";
            }
        }
        // Separate from the Raft work so that a failing tick still flushes what
        // was queued before it failed.
        try {
            ReconcilePeerReadersBestEffort();
            DrainNodes();
            const auto t1 = CurrentTime();
            if (t1 > t0 + dt) {
                co_await RunOnRaftWorker([this] { DebugPrint(); });
                t0 = t1;
            }
        } catch (const std::exception& ex) {
            std::cerr << "Raft tick: " << ex.what() << "\n";
        }
        co_await Poller.Sleep(sleep);
    }
    co_return;
}

namespace {
// Write-then-rename, with the file synced first, so a crash leaves the old or
// the new contents.
void SaveMembershipTargetFile(const std::string& path, const std::string& bytes) {
    const auto temporary = path + ".tmp";
    const int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "create membership target file");
    size_t written = 0;
    while (written < bytes.size()) {
        const auto result = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) { const int error = errno; ::close(fd); throw std::system_error(error, std::generic_category(), "write membership target file"); }
        written += size_t(result);
    }
    if (::fsync(fd) != 0) { const int error = errno; ::close(fd); throw std::system_error(error, std::generic_category(), "sync membership target file"); }
    ::close(fd);
    if (::rename(temporary.c_str(), path.c_str()) != 0)
        throw std::system_error(errno, std::generic_category(), "publish membership target file");
}
} // namespace

template<typename TSocket>
NNet::TValueTask<void> TRaftServer<TSocket>::FollowMembershipTarget(ITimeSource::Time now) {
    if (!MembershipTargetFileLoaded && !MembershipTargetFile.empty()) {
        MembershipTargetFileLoaded = true;
        std::ifstream in(MembershipTargetFile, std::ios::binary);
        if (in) {
            const std::string bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
            const auto saved = DecodeCommittedMembershipTarget(bytes);
            SavedMembershipTargetIndex = saved.first;
            co_await RunOnRaftWorker([this, saved] {
                Raft->SeedCommittedMembershipTarget(saved.first, saved.second);
            });
        }
    }
    const auto target = co_await RunOnRaftWorker([this] { return Raft->GetCommittedMembershipTarget(); });
    if (!target) co_return;
    if (!MembershipTargetFile.empty() && target->first > SavedMembershipTargetIndex) {
        SaveMembershipTargetFile(MembershipTargetFile, EncodeCommittedMembershipTarget(target->first, target->second));
        SavedMembershipTargetIndex = target->first;
    }
    // Endpoints first, on every replica: registration serializes with Raft work
    // itself. A failure leaves readiness reporting the missing target.
    const auto& retire = target->second.Retire;
    for (const auto& endpoint : target->second.Endpoints) {
        if (endpoint.Id == Raft->GetId() || std::binary_search(retire.begin(), retire.end(), endpoint.Id))
            continue;
        if (!PeerNodes.contains(endpoint.Id)) {
            try {
                RegisterPeerTarget(endpoint.Id, MembershipEndpointFactory(endpoint.Id, endpoint.Address));
                AppliedEndpointText[endpoint.Id] = endpoint.Address;
                FailedEndpointText.erase(endpoint.Id);
            } catch (const std::exception& ex) {
                // Retried every pass; said once per address.
                auto& failed = FailedEndpointText[endpoint.Id];
                if (failed != endpoint.Address) {
                    failed = endpoint.Address;
                    std::cerr << "Membership target: cannot register peer " << endpoint.Id << ": " << ex.what() << "\n";
                }
            }
            continue;
        }
        // A known peer whose committed address differs from the one in use moves
        // to it: the same node ID at a new address. Looked at once per change.
        auto applied = AppliedEndpointText.find(endpoint.Id);
        if (applied != AppliedEndpointText.end() && applied->second == endpoint.Address) continue;
        try {
            auto replacement = MembershipEndpointFactory(endpoint.Id, endpoint.Address);
            if (replacement->AddressText() != PeerNodes.at(endpoint.Id)->AddressText()) {
                ReplacePeerTarget(endpoint.Id, replacement);
                std::cerr << "Membership: peer " << endpoint.Id << " moved to " << endpoint.Address << "\n";
            }
            AppliedEndpointText[endpoint.Id] = endpoint.Address;
            FailedEndpointText.erase(endpoint.Id);
        } catch (const std::exception& ex) {
            auto& failed = FailedEndpointText[endpoint.Id];
            if (failed != endpoint.Address) {
                failed = endpoint.Address;
                std::cerr << "Membership target: cannot move peer " << endpoint.Id << " to " << endpoint.Address
                          << ": " << ex.what() << "\n";
            }
        }
    }
    auto status = co_await RunOnRaftWorker([this, voters = target->second.Voters, now] {
        return ReconcileMembershipStep(*Raft, voters, now);
    });
    if (status != MembershipStatus) {
        std::cerr << "Membership: " << status << "\n";
        MembershipStatus = std::move(status);
    }
    // Retire endpoints once a stable configuration equal to the target, and so
    // without them, has committed. UnregisterPeerTarget refuses active voters.
    if (!retire.empty()) {
        const bool settled = co_await RunOnRaftWorker([this, voters = target->second.Voters] {
            const auto configuration = Raft->GetConfigurationState();
            return !configuration.HasUncommittedConfiguration() && !configuration.Committed.IsJoint() &&
                configuration.Committed.OldVoters() == voters;
        });
        for (auto id : retire) {
            if (!settled || id == Raft->GetId() || !PeerNodes.contains(id)) continue;
            try {
                UnregisterPeerTarget(id);
                std::cerr << "Membership: retired peer " << id << "\n";
            } catch (const std::exception& ex) {
                std::cerr << "Membership target: cannot retire peer " << id << ": " << ex.what() << "\n";
            }
        }
    }
    co_return;
}

// TODO: Use TPoller::TSocket
template class TRaftServer<NNet::TSocket>;
template class TRaftServer<NNet::TSslSocket<NNet::TSocket>>;
template class TRaftServer<NNet::TRetirableSslSocket<NNet::TSocket>>;
#ifdef MINIRAFT_KV_POLLER
// A non-default poller selected for kv (benchmarks); see examples/CMakeLists.txt.
template class TRaftServer<NNet::MINIRAFT_KV_POLLER::TSocket>;
template class TRaftServer<NNet::TRetirableSslSocket<NNet::MINIRAFT_KV_POLLER::TSocket>>;
#endif
