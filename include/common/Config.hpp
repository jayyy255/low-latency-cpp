#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

namespace trading {

class Config {
public:
    bool loadFromFile(const std::string& path);

    std::string getString(const std::string& key, const std::string& defaultVal = "") const;
    int64_t     getInt(const std::string& key, int64_t defaultVal = 0) const;
    uint64_t    getUint(const std::string& key, uint64_t defaultVal = 0) const;
    double      getDouble(const std::string& key, double defaultVal = 0.0) const;
    bool        getBool(const std::string& key, bool defaultVal = false) const;

    void set(const std::string& key, const std::string& value);
    bool has(const std::string& key) const;

private:
    std::unordered_map<std::string, std::string> values_;
};

} // namespace trading

