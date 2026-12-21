#include "common/Config.hpp"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <sstream>

namespace trading {

namespace {
std::string trim(const std::string& s) {
    auto start = std::find_if_not(s.begin(), s.end(), [](unsigned char c) { return std::isspace(c); });
    auto end   = std::find_if_not(s.rbegin(), s.rend(), [](unsigned char c) { return std::isspace(c); }).base();
    if (start >= end) return "";
    return std::string(start, end);
}
} // namespace

bool Config::loadFromFile(const std::string& path) {
    std::ifstream in(path);
    if (!in.is_open()) return false;

    std::string line;
    while (std::getline(in, line)) {
        auto hashPos = line.find('#');
        if (hashPos != std::string::npos) {
            line = line.substr(0, hashPos);
        }
        line = trim(line);
        if (line.empty()) continue;

        auto eqPos = line.find('=');
        if (eqPos == std::string::npos) continue;

        std::string key = trim(line.substr(0, eqPos));
        std::string val = trim(line.substr(eqPos + 1));
        if (!key.empty()) {
            values_[key] = val;
        }
    }
    return true;
}

std::string Config::getString(const std::string& key, const std::string& defaultVal) const {
    auto it = values_.find(key);
    return it != values_.end() ? it->second : defaultVal;
}

int64_t Config::getInt(const std::string& key, int64_t defaultVal) const {
    auto it = values_.find(key);
    if (it == values_.end()) return defaultVal;
    try {
        return std::stoll(it->second);
    } catch (...) {
        return defaultVal;
    }
}

uint64_t Config::getUint(const std::string& key, uint64_t defaultVal) const {
    auto it = values_.find(key);
    if (it == values_.end()) return defaultVal;
    try {
        return std::stoull(it->second);
    } catch (...) {
        return defaultVal;
    }
}

double Config::getDouble(const std::string& key, double defaultVal) const {
    auto it = values_.find(key);
    if (it == values_.end()) return defaultVal;
    try {
        return std::stod(it->second);
    } catch (...) {
        return defaultVal;
    }
}

bool Config::getBool(const std::string& key, bool defaultVal) const {
    auto it = values_.find(key);
    if (it == values_.end()) return defaultVal;
    std::string v = it->second;
    std::transform(v.begin(), v.end(), v.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    if (v == "true" || v == "1" || v == "yes") return true;
    if (v == "false" || v == "0" || v == "no") return false;
    return defaultVal;
}

void Config::set(const std::string& key, const std::string& value) {
    values_[key] = value;
}

bool Config::has(const std::string& key) const {
    return values_.find(key) != values_.end();
}

} // namespace trading

