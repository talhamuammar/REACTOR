#include "reactor/reclaim.hpp"

#include <algorithm>

namespace reactor {

Decision Reclaimer::afterTask(const ArenaStats& s,
                              std::optional<std::uint64_t> (*available)()) {
    if (mode == Reclaim::Retain || broken)
        return {};
    if (mode == Reclaim::Immediate)
        return {s.touched > 0, 0, "immediate"};

    // History: if the task right after a reclaim needed most of what was given back, reclaiming
    // was premature; wait longer next time. Otherwise return to the normal cooldown.
    if (lastAdvised > 0) {
        cooldown = s.last * 2 >= lastAdvised ? std::min(cooldown * 2, tune.maxCooldown)
                                             : tune.cooldown;
        lastAdvised = 0;
    }
    ++sinceReclaim;
    recent[next++ % tune.window] = s.last;
    std::uint64_t need = *std::max_element(recent.begin(), recent.begin() + tune.window);

    // Advisory budget: the one rule that ignores the cooldown. Keep what the tasks need, within it.
    if (limit > 0 && s.touched > limit)
        return {true, std::min(need, limit), "over budget"};
    if (sinceReclaim < cooldown || s.touched < tune.minExcess)
        return {};
    // Memory pressure: give back everything unused. Checked only when a reclaim could happen.
    if (available) {
        auto free = available();
        if (free && *free < tune.pressureBelow)
            return {true, 0, "memory pressure"};
    }
    // Demand has dropped: recent tasks used well under what is resident.
    if (s.touched >= need + tune.minExcess && need * 2 <= s.touched)
        return {true, need, "demand dropped"};
    return {};
}

Decision Reclaimer::onIdle(const ArenaStats& s) {
    if (!wantsIdle(s))
        return {};
    return {true, 0, "idle", true};
}

void Reclaimer::applied(const Decision& d, std::uint64_t advised, bool failed) {
    if (failed) {
        broken = true;
        return;
    }
    sinceReclaim = 0;
    // Only a reclaim between tasks can be judged by the next task; after idle, reuse is expected.
    lastAdvised = d.idle ? 0 : advised;
}

}
