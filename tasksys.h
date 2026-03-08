#ifndef _TASKSYS_H
#define _TASKSYS_H

#include "itasksys.h"
#include <thread>
#include <vector>
#include <atomic>
#include <mutex>
#include <condition_variable>

class TaskSystemSerial : public ITaskSystem
{
public:
    TaskSystemSerial(int num_threads);
    ~TaskSystemSerial();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelSpawn : public ITaskSystem
{
private:
    int num_threads_;

public:
    TaskSystemParallelSpawn(int num_threads);
    ~TaskSystemParallelSpawn();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelThreadPoolSpinning : public ITaskSystem
{
private:
    int num_threads_;
    std::vector<std::thread> workers_;

    std::atomic<bool> shutdown_;
    std::atomic<bool> has_work_;

    IRunnable *current_runnable_;
    int total_tasks_;
    std::atomic<int> next_task_id_;
    std::atomic<int> finished_tasks_;

    std::mutex done_mutex_;
    std::condition_variable done_cv_;

    void workerLoop();

public:
    TaskSystemParallelThreadPoolSpinning(int num_threads);
    ~TaskSystemParallelThreadPoolSpinning();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelThreadPoolSleeping : public ITaskSystem
{
private:
    int num_threads_;
    std::vector<std::thread> workers_;

    bool shutdown_;
    bool has_work_;

    IRunnable *current_runnable_;
    int total_tasks_;
    int next_task_id_;
    int finished_tasks_;

    std::mutex mutex_;
    std::condition_variable work_cv_;
    std::condition_variable done_cv_;

    void workerLoop();

public:
    TaskSystemParallelThreadPoolSleeping(int num_threads);
    ~TaskSystemParallelThreadPoolSleeping();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks,
                            const std::vector<TaskID> &deps);
    void sync();
};

#endif