// Exercise the production node's atomic idle-eviction gate without a two-hour sleep.
#include <optical_node_manager_classes.h>
#include <future>
#include <iostream>
#include <stdexcept>

using optical_node_manager::ReadSessionTable;
using Outcome = ReadSessionTable::AcquireOutcome;
void Check(bool ok) { if (!ok) throw std::runtime_error("cache lifetime assertion failed"); }

void CheckIdleHandles() {
    using Clock = std::chrono::steady_clock;
    ReadSessionTable table;
    uint64_t active{}, idle{};
    Check(table.Acquire(1, "artifact", 10, 4, &active) == Outcome::kAcquired);
    Check(table.Acquire(1, "artifact", 10, 4, &idle) == Outcome::kAcquired);
    Check(!table.ReleasePrepare(1));
    const auto deadline = Clock::now() + table.IdleTimeout();
    {
        ReadSessionTable::ReadGuard first(table, active);
        Check(first.session().read_handle == active);
        {
            ReadSessionTable::ReadGuard second(table, active);
            Check(second.session().read_handle == active);
            Check(table.ExpireIdleSessions(deadline).empty());
            Check(table.Release(idle, nullptr) == 0);
        }
        // One of two concurrent reads has finished. Even a later sweep must skip this handle.
        Check(table.ExpireIdleSessions(deadline + table.IdleTimeout()).empty());
        Check(table.HasReaders(1));
    }
    Check(table.ExpireIdleSessions(Clock::now()).empty());
    Check(table.HasReaders(1));
    const auto cleanup = table.ExpireIdleSessions(Clock::now() + table.IdleTimeout());
    Check(cleanup.size() == 1 && cleanup.front() == 1 && !table.HasReaders(1));
    Check(table.Release(active, nullptr) == 0);
    Check(!table.ReleasePrepare(1));
    Check(table.Acquire(1, "artifact", 10, 4, &idle) == Outcome::kPrepareReleased);

    // Closing a handle while a read is in flight must retain that read's artifact.
    auto artifact = std::make_shared<optical_node_manager::ReadArtifact>();
    std::weak_ptr<optical_node_manager::ReadArtifact> weak = artifact;
    Check(table.Acquire(2, "shared", 10, 4, &active, std::move(artifact)) == Outcome::kAcquired);
    {
        ReadSessionTable::ReadGuard read(table, active);
        Check(table.Release(active, nullptr) == 2 && !weak.expired());
    }
    Check(weak.expired() && !table.HasReaders(2));

    // A concurrent close and sweep must drop the last reference exactly once.
    for (uint64_t task = 3; task < 35; ++task) {
        uint64_t handle{};
        Check(table.Acquire(task, "artifact", 10, 4, &handle) == Outcome::kAcquired);
        Check(!table.ReleasePrepare(task));
        std::promise<void> go;
        auto start = go.get_future().share();
        bool cleanable = false;
        auto close = std::async(std::launch::async, [&] {
            start.wait();
            return table.Release(handle, &cleanable);
        });
        go.set_value();
        auto expired = table.ExpireIdleSessions(Clock::now() + table.IdleTimeout());
        const auto closed = close.get();
        if (closed) Check(closed == task && cleanable && expired.empty());
        else Check(!cleanable && expired.size() == 1 && expired.front() == task);
        Check(!table.HasReaders(task));
        table.Forget(task);
    }
}

int main() {
    try {
        CheckIdleHandles();
        ReadSessionTable table;
        uint64_t first{}, second{};
        Check(table.Acquire(1, "artifact", 10, 4, &first) == Outcome::kAcquired);
        Check(!table.ExpireIfIdle(1));
        Check(table.Acquire(1, "artifact", 10, 4, &second) == Outcome::kAcquired);
        bool cleanable{};
        Check(table.Release(first, &cleanable) == 1 && !cleanable);
        Check(!table.ExpireIfIdle(1));
        Check(table.Release(second, &cleanable) == 1 && !cleanable);
        Check(table.ExpireIfIdle(1));
        Check(!table.ExpireIfIdle(1));
        Check(table.Acquire(1, "artifact", 10, 4, &first) == Outcome::kPrepareReleased);
        // If acquisition wins the race, eviction must defer; if eviction wins, open must fail.
        for (uint64_t task = 2; task < 102; ++task) {
            std::promise<void> go; auto start = go.get_future().share();
            uint64_t handle{};
            auto open = std::async(std::launch::async, [&] {
                start.wait(); return table.Acquire(task, "artifact", 10, 4, &handle);
            });
            auto expire = std::async(std::launch::async, [&] {
                start.wait(); return table.ExpireIfIdle(task);
            });
            go.set_value(); auto outcome = open.get(); bool removed = expire.get();
            if (outcome == Outcome::kAcquired) {
                Check(!removed);
                Check(table.Release(handle, &cleanable) == task && !cleanable);
                Check(table.ExpireIfIdle(task));
            } else {
                Check(outcome == Outcome::kPrepareReleased && removed);
            }
        }
        std::cout << "PASS: node-owned cache protects readers and atomically excludes new opens on eviction\n";
        return 0;
    } catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
