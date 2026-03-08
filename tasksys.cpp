#include "tasksys.h"
#include <algorithm>
#include <thread>
#include <vector>
#include <atomic>
#include <mutex>
#include <condition_variable>

IRunnable::~IRunnable() {}

ITaskSystem::ITaskSystem(int num_threads) {}
ITaskSystem::~ITaskSystem() {}

/*
 * ================================================================
 * Serial task system implementation
 * ================================================================
 */

const char *TaskSystemSerial::name()
{
    return "Serial";
}

TaskSystemSerial::TaskSystemSerial(int num_threads) : ITaskSystem(num_threads) {}

TaskSystemSerial::~TaskSystemSerial() {}

void TaskSystemSerial::run(IRunnable *runnable, int num_total_tasks)
{
    for (int i = 0; i < num_total_tasks; i++)
    {
        runnable->runTask(i, num_total_tasks);
    }
}

TaskID TaskSystemSerial::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                          const std::vector<TaskID> &deps)
{
    return 0;
}

void TaskSystemSerial::sync()
{
    return;
}

/*
 * ================================================================
 * Parallel Spawn task system
 * ================================================================
 */

const char *TaskSystemParallelSpawn::name()
{
    return "Parallel + Always Spawn";
}

TaskSystemParallelSpawn::TaskSystemParallelSpawn(int num_threads)
    : ITaskSystem(num_threads), num_threads_(num_threads) {}

TaskSystemParallelSpawn::~TaskSystemParallelSpawn() {}

void TaskSystemParallelSpawn::run(IRunnable *runnable, int num_total_tasks)
{
    if (num_total_tasks <= 0)
        return;

    int threads_to_use = std::min(num_threads_, num_total_tasks);

    if (threads_to_use <= 1)
    {
        for (int i = 0; i < num_total_tasks; i++)
        {
            runnable->runTask(i, num_total_tasks);
        }
        return;
    }

    int base = num_total_tasks / threads_to_use;
    int extra = num_total_tasks % threads_to_use;

    std::vector<std::thread> threads;
    threads.reserve(threads_to_use);

    int start = 0;
    for (int t = 0; t < threads_to_use; t++)
    {
        int count = base + (t < extra ? 1 : 0);
        int end = start + count;

        threads.emplace_back([=]() {
            for (int i = start; i < end; i++)
            {
                runnable->runTask(i, num_total_tasks);
            }
        });

        start = end;
    }

    for (auto &th : threads)
    {
        th.join();
    }
}

TaskID TaskSystemParallelSpawn::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                 const std::vector<TaskID> &deps)
{
    return 0;
}

void TaskSystemParallelSpawn::sync()
{
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Spinning
 * ================================================================
 */

const char *TaskSystemParallelThreadPoolSpinning::name()
{
    return "Parallel + Thread Pool + Spin";
}

TaskSystemParallelThreadPoolSpinning::TaskSystemParallelThreadPoolSpinning(int num_threads)
    : ITaskSystem(num_threads),
      num_threads_(num_threads),
      shutdown_(false),
      has_work_(false),
      current_runnable_(nullptr),
      total_tasks_(0),
      next_task_id_(0),
      finished_tasks_(0)
{
    for (int i = 0; i < num_threads_; i++)
    {
        workers_.emplace_back(&TaskSystemParallelThreadPoolSpinning::workerLoop, this);
    }
}

void TaskSystemParallelThreadPoolSpinning::workerLoop()
{
    while (!shutdown_)
    {
        if (!has_work_)
        {
            std::this_thread::yield();
            continue;
        }

        int my_task = next_task_id_.fetch_add(1);

        if (my_task < total_tasks_)
        {
            current_runnable_->runTask(my_task, total_tasks_);

            int done = finished_tasks_.fetch_add(1) + 1;
            if (done == total_tasks_)
            {
                has_work_ = false;
                std::unique_lock<std::mutex> lock(done_mutex_);
                done_cv_.notify_one();
            }
        }
        else
        {
            std::this_thread::yield();
        }
    }
}

TaskSystemParallelThreadPoolSpinning::~TaskSystemParallelThreadPoolSpinning()
{
    shutdown_ = true;

    for (auto &th : workers_)
    {
        if (th.joinable())
            th.join();
    }
}

void TaskSystemParallelThreadPoolSpinning::run(IRunnable *runnable, int num_total_tasks)
{
    if (num_total_tasks <= 0)
        return;

    current_runnable_ = runnable;
    total_tasks_ = num_total_tasks;
    next_task_id_ = 0;
    finished_tasks_ = 0;
    has_work_ = true;

    std::unique_lock<std::mutex> lock(done_mutex_);
    done_cv_.wait(lock, [&]() {
        return finished_tasks_ == num_total_tasks;
    });
}

TaskID TaskSystemParallelThreadPoolSpinning::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                              const std::vector<TaskID> &deps)
{
    return 0;
}

void TaskSystemParallelThreadPoolSpinning::sync()
{
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Sleeping
 * ================================================================
 */

const char *TaskSystemParallelThreadPoolSleeping::name()
{
    return "Parallel + Thread Pool + Sleep";
}

TaskSystemParallelThreadPoolSleeping::TaskSystemParallelThreadPoolSleeping(int num_threads)
    : ITaskSystem(num_threads),
      num_threads_(num_threads),
      shutdown_(false),
      has_work_(false),
      current_runnable_(nullptr),
      total_tasks_(0),
      next_task_id_(0),
      finished_tasks_(0)
{
    for (int i = 0; i < num_threads_; i++)
    {
        workers_.emplace_back(&TaskSystemParallelThreadPoolSleeping::workerLoop, this);
    }
}

void TaskSystemParallelThreadPoolSleeping::workerLoop()
{
    while (true)
    {
        int my_task = -1;
        IRunnable *runnable = nullptr;
        int total = 0;

        {
            std::unique_lock<std::mutex> lock(mutex_);
            work_cv_.wait(lock, [&]() {
                return shutdown_ || has_work_;
            });

            if (shutdown_)
                return;

            if (next_task_id_ < total_tasks_)
            {
                my_task = next_task_id_++;
                runnable = current_runnable_;
                total = total_tasks_;
            }
            else
            {
                continue;
            }
        }

        runnable->runTask(my_task, total);

        {
            std::unique_lock<std::mutex> lock(mutex_);
            finished_tasks_++;

            if (finished_tasks_ == total_tasks_)
            {
                has_work_ = false;
                done_cv_.notify_one();
            }
        }
    }
}

TaskSystemParallelThreadPoolSleeping::~TaskSystemParallelThreadPoolSleeping()
{
    {
        std::unique_lock<std::mutex> lock(mutex_);
        shutdown_ = true;
    }

    work_cv_.notify_all();

    for (auto &th : workers_)
    {
        if (th.joinable())
            th.join();
    }
}

void TaskSystemParallelThreadPoolSleeping::run(IRunnable *runnable, int num_total_tasks)
{
    if (num_total_tasks <= 0)
        return;

    {
        std::unique_lock<std::mutex> lock(mutex_);
        current_runnable_ = runnable;
        total_tasks_ = num_total_tasks;
        next_task_id_ = 0;
        finished_tasks_ = 0;
        has_work_ = true;
    }

    work_cv_.notify_all();

    std::unique_lock<std::mutex> lock(mutex_);
    done_cv_.wait(lock, [&]() {
        return finished_tasks_ == num_total_tasks;
    });
}

TaskID TaskSystemParallelThreadPoolSleeping::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                                                              const std::vector<TaskID> &deps)
{
    return 0;
}

void TaskSystemParallelThreadPoolSleeping::sync()
{
    return;
}