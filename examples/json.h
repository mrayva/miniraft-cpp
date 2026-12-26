#pragma once

// Minimal JSON and base64 for the examples: the Maelstrom node and the etcd
// gateway. Objects, arrays, strings, numbers, booleans and null; numbers are
// int64 when they have no fraction or exponent and fit, else double.

#include <cctype>
#include <cstdint>
#include <cstring>
#include <map>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace NJson {

struct TJson;
using TJsonObject = std::map<std::string, TJson>;
using TJsonArray = std::vector<TJson>;

struct TJson {
    std::variant<std::nullptr_t, bool, int64_t, double, std::string, TJsonArray, TJsonObject> Value;

    bool IsNumber() const { return std::holds_alternative<int64_t>(Value); }
    bool IsString() const { return std::holds_alternative<std::string>(Value); }
    bool IsObject() const { return std::holds_alternative<TJsonObject>(Value); }
    bool IsArray() const { return std::holds_alternative<TJsonArray>(Value); }
    bool IsBool() const { return std::holds_alternative<bool>(Value); }
    int64_t Int() const {
        if (!IsNumber()) throw std::invalid_argument("expected an integer");
        return std::get<int64_t>(Value);
    }
    const std::string& Str() const {
        if (!IsString()) throw std::invalid_argument("expected a string");
        return std::get<std::string>(Value);
    }
    const TJsonArray& Arr() const {
        if (!IsArray()) throw std::invalid_argument("expected an array");
        return std::get<TJsonArray>(Value);
    }
    const TJsonObject& Obj() const {
        if (!IsObject()) throw std::invalid_argument("expected an object");
        return std::get<TJsonObject>(Value);
    }
    bool Bool() const {
        if (!IsBool()) throw std::invalid_argument("expected a boolean");
        return std::get<bool>(Value);
    }
    const TJson* Find(const std::string& key) const {
        const auto& object = Obj();
        const auto it = object.find(key);
        return it == object.end() ? nullptr : &it->second;
    }
    const TJson& At(const std::string& key) const {
        if (const auto* value = Find(key)) return *value;
        throw std::invalid_argument("missing field " + key);
    }
};

class TJsonParser {
public:
    static constexpr int MaxDepth = 64;

    explicit TJsonParser(std::string_view text) : Text(text) { }
    TJson Parse() {
        auto value = ParseValue(0);
        Skip();
        if (Pos != Text.size()) throw std::invalid_argument("trailing JSON");
        return value;
    }
    // Parses one value and leaves the rest, for bodies holding several.
    TJson ParseNext() { return ParseValue(0); }
    bool AtEnd() { Skip(); return Pos == Text.size(); }

private:
    void Skip() { while (Pos < Text.size() && isspace(static_cast<unsigned char>(Text[Pos]))) ++Pos; }
    char Peek() { Skip(); if (Pos >= Text.size()) throw std::invalid_argument("short JSON"); return Text[Pos]; }
    void Expect(char c) { if (Peek() != c) throw std::invalid_argument("bad JSON"); ++Pos; }
    bool Literal(std::string_view word) {
        if (Text.substr(Pos, word.size()) != word) return false;
        Pos += word.size();
        return true;
    }
    TJson ParseValue(int depth) {
        if (depth > MaxDepth) throw std::invalid_argument("JSON nested too deep");
        const char c = Peek();
        if (c == '{') {
            ++Pos;
            TJsonObject object;
            if (Peek() == '}') { ++Pos; return {object}; }
            while (true) {
                if (Peek() != '"') throw std::invalid_argument("bad JSON object key");
                auto key = ParseString();
                Expect(':');
                object.insert_or_assign(std::move(key), ParseValue(depth + 1));
                if (Peek() == ',') { ++Pos; continue; }
                Expect('}');
                return {std::move(object)};
            }
        }
        if (c == '[') {
            ++Pos;
            TJsonArray array;
            if (Peek() == ']') { ++Pos; return {array}; }
            while (true) {
                array.push_back(ParseValue(depth + 1));
                if (Peek() == ',') { ++Pos; continue; }
                Expect(']');
                return {std::move(array)};
            }
        }
        if (c == '"') return {ParseString()};
        if (Literal("true")) return {true};
        if (Literal("false")) return {false};
        if (Literal("null")) return {nullptr};
        const auto start = Pos;
        if (Text[Pos] == '-') ++Pos;
        bool real = false;
        while (Pos < Text.size() && (isdigit(static_cast<unsigned char>(Text[Pos])) ||
                Text[Pos] == '.' || Text[Pos] == 'e' || Text[Pos] == 'E' || Text[Pos] == '+' || Text[Pos] == '-')) {
            real |= !isdigit(static_cast<unsigned char>(Text[Pos]));
            ++Pos;
        }
        const std::string number(Text.substr(start, Pos - start));
        if (number.empty() || number == "-") throw std::invalid_argument("bad JSON value");
        if (!real) {
            try {
                return {static_cast<int64_t>(std::stoll(number))};
            } catch (const std::out_of_range&) {
            }
        }
        return {std::stod(number)};
    }
    unsigned Hex4() {
        if (Pos + 4 > Text.size()) throw std::invalid_argument("bad JSON escape");
        unsigned code = 0;
        for (int i = 0; i < 4; ++i) {
            const char h = Text[Pos++];
            code <<= 4;
            if (h >= '0' && h <= '9') code |= unsigned(h - '0');
            else if (h >= 'a' && h <= 'f') code |= unsigned(h - 'a' + 10);
            else if (h >= 'A' && h <= 'F') code |= unsigned(h - 'A' + 10);
            else throw std::invalid_argument("bad JSON escape");
        }
        return code;
    }
    static void Utf8(std::string& out, unsigned code) {
        if (code < 0x80) {
            out += char(code);
        } else if (code < 0x800) {
            out += char(0xC0 | (code >> 6));
            out += char(0x80 | (code & 0x3F));
        } else if (code < 0x10000) {
            out += char(0xE0 | (code >> 12));
            out += char(0x80 | ((code >> 6) & 0x3F));
            out += char(0x80 | (code & 0x3F));
        } else {
            out += char(0xF0 | (code >> 18));
            out += char(0x80 | ((code >> 12) & 0x3F));
            out += char(0x80 | ((code >> 6) & 0x3F));
            out += char(0x80 | (code & 0x3F));
        }
    }
    std::string ParseString() {
        Expect('"');
        std::string out;
        while (true) {
            if (Pos >= Text.size()) throw std::invalid_argument("unterminated JSON string");
            const char c = Text[Pos++];
            if (c == '"') return out;
            if (c != '\\') { out += c; continue; }
            if (Pos >= Text.size()) throw std::invalid_argument("bad JSON escape");
            const char e = Text[Pos++];
            switch (e) {
            case 'n': out += '\n'; break;
            case 't': out += '\t'; break;
            case 'r': out += '\r'; break;
            case 'b': out += '\b'; break;
            case 'f': out += '\f'; break;
            case '"': case '\\': case '/': out += e; break;
            case 'u': {
                auto code = Hex4();
                if (code >= 0xD800 && code < 0xDC00 && Text.substr(Pos, 2) == "\\u") {
                    Pos += 2;
                    const auto low = Hex4();
                    if (low < 0xDC00 || low > 0xDFFF) throw std::invalid_argument("bad JSON surrogate");
                    code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                }
                Utf8(out, code);
                break;
            }
            default: throw std::invalid_argument("bad JSON escape");
            }
        }
    }
    std::string_view Text;
    size_t Pos = 0;
};

// A JSON string literal for text.
inline std::string Quote(std::string_view text) {
    static constexpr char Hex[] = "0123456789abcdef";
    std::string out = "\"";
    for (const char c : text) {
        if (c == '"' || c == '\\') { out += '\\'; out += c; }
        else if (c == '\n') out += "\\n";
        else if (c == '\r') out += "\\r";
        else if (c == '\t') out += "\\t";
        else if (static_cast<unsigned char>(c) < 0x20) {
            out += "\\u00";
            out += Hex[(c >> 4) & 0xF];
            out += Hex[c & 0xF];
        } else {
            out += c;
        }
    }
    return out + "\"";
}

inline constexpr char Base64Alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

inline std::string Base64(std::string_view data) {
    std::string out;
    out.reserve((data.size() + 2) / 3 * 4);
    uint32_t buffer = 0;
    int bits = 0;
    for (const unsigned char c : data) {
        buffer = (buffer << 8) | c;
        bits += 8;
        while (bits >= 6) { bits -= 6; out += Base64Alphabet[(buffer >> bits) & 63]; }
    }
    if (bits) out += Base64Alphabet[(buffer << (6 - bits)) & 63];
    while (out.size() % 4) out += '=';
    return out;
}

// Standard or URL-safe alphabet, padding optional.
inline std::string Unbase64(std::string_view text) {
    std::string out;
    out.reserve(text.size() / 4 * 3 + 3);
    uint32_t buffer = 0;
    int bits = 0;
    size_t i = 0;
    for (; i < text.size() && text[i] != '='; ++i) {
        char c = text[i];
        if (c == '-') c = '+';
        else if (c == '_') c = '/';
        const auto* found = c ? strchr(Base64Alphabet, c) : nullptr;
        if (!found) throw std::invalid_argument("illegal base64 data");
        buffer = (buffer << 6) | uint32_t(found - Base64Alphabet);
        bits += 6;
        if (bits >= 8) { bits -= 8; out += char((buffer >> bits) & 0xff); }
    }
    for (; i < text.size(); ++i) {
        if (text[i] != '=') throw std::invalid_argument("illegal base64 data");
    }
    return out;
}

} // namespace NJson
