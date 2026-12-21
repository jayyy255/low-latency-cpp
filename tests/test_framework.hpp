#pragma once

#include <cmath>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace trading::test {

struct TestCase {
    std::string           name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> tests;
    return tests;
}

inline int& failCount() {
    static int fails = 0;
    return fails;
}

struct Registrar {
    Registrar(const char* name, std::function<void()> fn) {
        registry().push_back(TestCase{name, std::move(fn)});
    }
};

inline int runAllTests() {
    int passed = 0;
    int failed = 0;
    for (const auto& tc : registry()) {
        int before = failCount();
        try {
            tc.fn();
        } catch (const std::exception& ex) {
            ++failCount();
            std::cerr << "  [EXCEPTION] " << tc.name << ": " << ex.what() << "\n";
        }
        if (failCount() == before) {
            std::cout << "[  PASS  ] " << tc.name << "\n";
            ++passed;
        } else {
            std::cout << "[  FAIL  ] " << tc.name << "\n";
            ++failed;
        }
    }
    std::cout << "\nSummary: " << passed << " passed, " << failed << " failed.\n";
    return failed == 0 ? 0 : 1;
}

} // namespace trading::test

#define TEST_CASE(name)                                                         \
    static void test_fn_##name();                                               \
    static trading::test::Registrar test_reg_##name(#name, test_fn_##name);     \
    static void test_fn_##name()

#define EXPECT_TRUE(cond)                                                       \
    do {                                                                        \
        if (!(cond)) {                                                          \
            ++trading::test::failCount();                                       \
            std::cerr << "  EXPECT_TRUE failed at " << __FILE__ << ":" << __LINE__ \
                      << " (" #cond ")\n";                                      \
        }                                                                       \
    } while (0)

#define EXPECT_FALSE(cond) EXPECT_TRUE(!(cond))

#define EXPECT_EQ(a, b)                                                         \
    do {                                                                        \
        auto _a = (a);                                                          \
        auto _b = (b);                                                          \
        if (!(_a == _b)) {                                                      \
            ++trading::test::failCount();                                       \
            std::cerr << "  EXPECT_EQ failed at " << __FILE__ << ":" << __LINE__ \
                      << " (" #a " == " #b ") got [" << _a << "] vs [" << _b << "]\n"; \
        }                                                                       \
    } while (0)

#define EXPECT_GT(a, b)                                                         \
    do {                                                                        \
        auto _a = (a);                                                          \
        auto _b = (b);                                                          \
        if (!(_a > _b)) {                                                       \
            ++trading::test::failCount();                                       \
            std::cerr << "  EXPECT_GT failed at " << __FILE__ << ":" << __LINE__ \
                      << " (" #a " > " #b ") got [" << _a << "] vs [" << _b << "]\n"; \
        }                                                                       \
    } while (0)

#define EXPECT_GE(a, b)                                                         \
    do {                                                                        \
        auto _a = (a);                                                          \
        auto _b = (b);                                                          \
        if (!(_a >= _b)) {                                                      \
            ++trading::test::failCount();                                       \
            std::cerr << "  EXPECT_GE failed at " << __FILE__ << ":" << __LINE__ \
                      << " (" #a " >= " #b ") got [" << _a << "] vs [" << _b << "]\n"; \
        }                                                                       \
    } while (0)

