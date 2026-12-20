// reactor_worker: runs one task for the fork+exec model and writes the result to a descriptor.
// Usage: reactor_worker kind id seed size fd
#include "reactor/util.hpp"
#include "reactor/workload.hpp"

#include <climits>
#include <exception>

int main(int argc, char** argv) {
    if (argc != 6)
        return 2;
    auto kind = reactor::parseNum(argv[1]);
    auto id = reactor::parseNum(argv[2]);
    auto seed = reactor::parseNum(argv[3]);
    auto size = reactor::parseNum(argv[4]);
    auto fd = reactor::parseNum(argv[5]);
    if (!kind || *kind > static_cast<unsigned>(reactor::Kind::State) || !id || !seed || !size ||
        !fd || *fd > INT_MAX)
        return 2;

    try {
        std::uint64_t result =
            reactor::runTask({static_cast<reactor::Kind>(*kind), *id, *seed, *size});
        return reactor::writeFull(static_cast<int>(*fd), &result, sizeof(result)) ? 0 : 1;
    } catch (const std::exception&) {
        return 1;
    }
}
