#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>

// --- Data Structures ---

// Represents a single task for a thread to execute
typedef struct Job {
    void (*function)(void *arg); // Function pointer for the task
    void *arg;                   // Argument for the function
    struct Job *next;
} Job;

// The thread pool structure
typedef struct ThreadPool {
    pthread_t *threads;          // Array of worker threads
    int num_threads;
    Job *queue_head;             // Head of the job queue
    Job *queue_tail;             // Tail of the job queue
    pthread_mutex_t queue_mutex; // Mutex to protect the queue
    pthread_cond_t queue_cond;   // Condition variable to signal new jobs
    int shutdown;
} ThreadPool;


// --- Worker Thread Logic ---

void *worker_thread_function(void *arg) {
    ThreadPool *pool = (ThreadPool *)arg;
    while (1) {
        pthread_mutex_lock(&pool->queue_mutex);

        // Wait for a job or shutdown signal
        while (pool->queue_head == NULL && !pool->shutdown) {
            pthread_cond_wait(&pool->queue_cond, &pool->queue_mutex);
        }

        if (pool->shutdown) {
            pthread_mutex_unlock(&pool->queue_mutex);
            pthread_exit(NULL);
        }

        // Dequeue a job
        Job *job = pool->queue_head;
        pool->queue_head = pool->queue_head->next;
        if (pool->queue_head == NULL) {
            pool->queue_tail = NULL;
        }

        pthread_mutex_unlock(&pool->queue_mutex);

        // Execute the job
        (job->function)(job->arg);
        free(job);
    }
    return NULL;
}


// --- Public API Functions ---

ThreadPool *thread_pool_create(int num_threads) {
    ThreadPool *pool = malloc(sizeof(ThreadPool));
    pool->num_threads = num_threads;
    pool->shutdown = 0;
    pool->threads = malloc(sizeof(pthread_t) * num_threads);
    pool->queue_head = NULL;
    pool->queue_tail = NULL;

    pthread_mutex_init(&pool->queue_mutex, NULL);
    pthread_cond_init(&pool->queue_cond, NULL);

    for (int i = 0; i < num_threads; i++) {
        pthread_create(&pool->threads[i], NULL, worker_thread_function, pool);
    }

    return pool;
}

void thread_pool_add_job(ThreadPool *pool, void (*function)(void *), void *arg) {
    Job *job = malloc(sizeof(Job));
    job->function = function;
    job->arg = arg;
    job->next = NULL;

    pthread_mutex_lock(&pool->queue_mutex);

    if (pool->queue_tail) {
        pool->queue_tail->next = job;
    } else {
        pool->queue_head = job;
    }
    pool->queue_tail = job;

    // Signal one worker thread that a job is available
    pthread_cond_signal(&pool->queue_cond);
    pthread_mutex_unlock(&pool->queue_mutex);
}

void thread_pool_destroy(ThreadPool *pool) {
    pthread_mutex_lock(&pool->queue_mutex);
    pool->shutdown = 1;
    // Broadcast to all threads to wake them up
    pthread_cond_broadcast(&pool->queue_cond);
    pthread_mutex_unlock(&pool->queue_mutex);

    for (int i = 0; i < pool->num_threads; i++) {
        pthread_join(pool->threads[i], NULL);
    }

    free(pool->threads);
    // Free any remaining jobs in the queue
    Job *current = pool->queue_head;
    while(current) {
        Job* temp = current;
        current = current->next;
        free(temp);
    }
    
    pthread_mutex_destroy(&pool->queue_mutex);
    pthread_cond_destroy(&pool->queue_cond);
    free(pool);
}

// --- Example Usage ---

void sample_task(void *arg) {
    int task_id = *(int *)arg;
    printf("Thread %ld is executing task #%d\n", pthread_self(), task_id);
    sleep(1); // Simulate work
    free(arg); // Free the memory allocated for the argument
}

int main() {
    printf("Creating a thread pool with 4 worker threads.\n");
    ThreadPool *pool = thread_pool_create(4);

    printf("Adding 10 tasks to the job queue...\n");
    for (int i = 0; i < 10; i++) {
        int *task_id = malloc(sizeof(int));
        *task_id = i;
        thread_pool_add_job(pool, sample_task, task_id);
    }

    printf("Waiting for tasks to complete... (waiting 5 seconds)\n");
    sleep(5);

    printf("Destroying the thread pool.\n");
    thread_pool_destroy(pool);

    printf("All tasks finished.\n");
    return 0;
}