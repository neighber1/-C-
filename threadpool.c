#include "threadpool.h"
#include <pthread.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

const int NAF=2;
//任务结构体
typedef struct Task
{
    void (*fuction)(void* arg);//任务函数
    void* arg;//记录参数
}Task;

//线程池结构体
typedef struct Threadpool
{
    //1.任务队列
        Task *taskQ;

        int queueCapacity;//容量
        int queueSize;//当前任务数
        int queueFront;//队头->取数据
        int queueRear;//队尾->加数据

    //2.工作线程的ID
        pthread_t *threadIDs;
    //3.管理者线程
        pthread_t managerID;
    //4.最大工作线程数量
        int maxNum;
    //5.最小工作线程数量
        int minNum;
    //6.正在工作的线程数量
        int busyNum;
    //7.应该销毁的线程数
        int exitNum;
    //8.存活的线程数量
        int liveNum;
    //9.锁线程池的锁
        pthread_mutex_t mutexPool;
    //10.锁busyNum的锁
        pthread_mutex_t mutexBusy;
    //11.任务队列是不是满了
        pthread_cond_t notFull;
    //12.任务队列是不是空的
        pthread_cond_t notEmpty;

    //13.是否关闭，是否要销毁线程池，销毁为1，反之为0
        int shutdown;
}Threadpool;

Threadpool* threadpoolCreate(int min,int max,int queueCapacity)
{
     //线程池
     Threadpool* pool=(Threadpool*)malloc(sizeof(Threadpool));
    do{
        if(pool==NULL)
        {
            printf("malloc pool fail...\n");
            break;
        }

        //线程
        pool->threadIDs=(pthread_t*)malloc(sizeof(pthread_t)*max);
        if(pool->threadIDs==NULL)
        {
            printf("malloc threadIDs fail...\n");
            break;
        }
        memset(pool->threadIDs,0,sizeof(pthread_t)*max);
        pool->minNum=min;
        pool->maxNum=max;
        pool->busyNum=0;
        pool->exitNum=0;
        pool->liveNum=min; //=minNum
        
        if(pthread_mutex_init(&pool->mutexPool,NULL)!=0||
            pthread_mutex_init(&pool->mutexBusy,NULL)!=0||
            pthread_cond_init(&pool->notFull,NULL)!=0||
            pthread_cond_init(&pool->notEmpty,NULL)!=0)
        {
            printf("mutex or condition init fail..\n");
            break;
        }

        //任务队列
        pool->taskQ=(Task*)malloc(sizeof(Task)*queueCapacity);
        if(pool->taskQ==NULL)
        {
            printf("malloc taskQ fail ...\n");
            break;
        }
        pool->queueCapacity=queueCapacity;
        pool->queueSize=0;
        pool->queueFront=0;
        pool->queueRear=0;

        pool->shutdown=0;

        //创建线程
        pthread_create(&pool->managerID,NULL,manager,pool);
        for(int i=0;i<min;i++)
        {
            pthread_create(&pool->threadIDs[i],NULL,worker,pool);
        }
        return pool;
    }while(0);

    if(pool&&pool->threadIDs) free(pool->threadIDs);
    if(pool&&pool->taskQ) free(pool->taskQ);
    if(pool) free(pool);
    return NULL;
}

void* worker(void* arg)
{
    Threadpool* pool=(Threadpool*)arg;
    while(1)
    {
        pthread_mutex_lock(&pool->mutexPool);
        //判断任务队列是否为空
        //写while循环不写if,系统有虚假唤醒现象，防止线程被唤醒时队列为空
        while(pool->queueSize==0&&pool->shutdown==0)
        {
            //阻塞工作线程
            pthread_cond_wait(&pool->notEmpty,&pool->mutexPool);//由生产者唤醒

            //判断是不是要销毁线程
            if(pool->exitNum>0)
            {
                pool->exitNum--;
                if(pool->liveNum>pool->minNum)
                {
                     pool->liveNum--;
                     pthread_mutex_unlock(&pool->mutexPool);
                    threadExit(pool);
                }
            }
        }
        //判断线程池是否被关闭了
        if(pool->shutdown==1)
        {
            pthread_mutex_unlock(&pool->mutexPool);
            threadExit(pool);
        }
        //从任务队列取出任务
        Task task;
        task.fuction=pool->taskQ[pool->queueFront].fuction;
        task.arg=pool->taskQ[pool->queueFront].arg;
    
        //任务队列变化，移动头结点,循环队列
        pool->queueFront=(pool->queueFront+1)%pool->queueCapacity;
        pool->queueSize--;

        pthread_cond_signal(&pool->notFull);
        pthread_mutex_unlock(&pool->mutexPool);//线程任务为私事，且耗时长，故在锁外执行


        //线程执行任务，busyNum+1
        printf("thread %ld start working...\n",pthread_self());
        pthread_mutex_lock(&pool->mutexBusy);
        pool->busyNum++;
        pthread_mutex_unlock(&pool->mutexBusy);

        //传递堆内存,避免被释放
        task.fuction(task.arg);
        free(task.arg);
        task.arg=NULL;

        //任务完成，busyNum-1
        printf("thread %ld end working...\n",pthread_self());
        pthread_mutex_lock(&pool->mutexBusy);
        pool->busyNum--;
        pthread_mutex_unlock(&pool->mutexBusy);
    }
    return NULL;
}

void* manager(void* arg)
{
    Threadpool* pool=(Threadpool*)arg;
    while(!pool->shutdown)
    {
        sleep(3);
        //取出线程池中任务数量和当前线程的数量
        pthread_mutex_lock(&pool->mutexPool);
        int liveNum=pool->liveNum;
        int queueSize=pool->queueSize;
         pthread_mutex_unlock(&pool->mutexPool);

        //取出线程池忙线程的数量
        pthread_mutex_lock(&pool->mutexBusy);
        int  busyNum=pool->busyNum;
        pthread_mutex_unlock(&pool->mutexBusy);

        //添加线程
            //任务的个数>存活的线程数&&存活的线程数<最大线程数
            //管理者3s检测一次，不求精准，故不用全程加锁；
        if(queueSize>liveNum&&liveNum<pool->maxNum)
        {
            int count=0;
           pthread_mutex_lock(&pool->mutexPool);
           for(int i=0;i<pool->maxNum&&count<NAF&&pool->liveNum<pool->maxNum;i++)
           {
            if(pool->threadIDs[i]==0)
                {
                    pthread_create(&pool->threadIDs[i],NULL,worker,pool);
                    count++;
                    pool->liveNum++;
                }
           }
           pthread_mutex_unlock(&pool->mutexPool);
        }
        //销毁线程
        //忙线程数*2<存活的线程数&&存活的线程数>最小线程数
        if(busyNum*2<liveNum&&liveNum>pool->minNum)
        {
            pthread_mutex_lock(&pool->mutexPool);
            pool->exitNum=NAF;
            pthread_mutex_unlock(&pool->mutexPool);
            //让工作线程自杀
            for(int i=0;i<NAF;i++)
            {
                pthread_cond_signal(&pool->notEmpty);
            }
        }
    }
    return NULL;
}

void threadExit(Threadpool* pool)
{
    pthread_t tid=pthread_self();
    pthread_mutex_lock(&pool->mutexPool);
    for(int i=0;i<pool->maxNum;i++)
    {
        if(pool->threadIDs[i]==tid)
        {
            pool->threadIDs[i]=0;
            printf("threadExit() called, %ld exiting...\n",tid);
            break;
        }
    }
    pthread_mutex_unlock(&pool->mutexPool);
    pthread_exit(NULL);
    return ;
}

void threadPoolAdd(Threadpool* pool,void (*func)(void*),void* arg)
{
    pthread_mutex_lock(&pool->mutexPool);
    while(pool->queueSize==pool->queueCapacity&&!pool->shutdown)
    {
        //阻塞生产者
        pthread_cond_wait(&pool->notFull,&pool->mutexPool);
    }
    if(pool->shutdown)
    {
        pthread_mutex_unlock(&pool->mutexPool);
        return;
    }

    //添加任务
    pool->taskQ[pool->queueRear].fuction=func;
    pool->taskQ[pool->queueRear].arg=arg;
    pool->queueRear=(pool->queueRear+1)%pool->queueCapacity;
    pool->queueSize++;

    pthread_cond_signal(&pool->notEmpty);
    pthread_mutex_unlock(&pool->mutexPool);
}

int threadPoolBusyNum(Threadpool* pool)
{
    pthread_mutex_lock(&pool->mutexBusy);
    int busyNum=pool->busyNum;
    pthread_mutex_unlock(&pool->mutexBusy);
    return busyNum;
}

int threadPoolAliveNum(Threadpool* pool)
{
    pthread_mutex_lock(&pool->mutexPool);
    int aliveNum=pool->liveNum;
    pthread_mutex_unlock(&pool->mutexPool);
    return aliveNum;
}

int threadPoolDestroy(Threadpool* pool)
{
    if(pool==NULL)
    {
        return -1;
    }

    //关闭线程池
    pool->shutdown=1;
    
    //阻塞回收管理者线程
    pthread_join(pool->managerID,NULL);
    //唤醒阻塞的工作线程
    for(int i=0;i<pool->liveNum;i++)
    {
        pthread_cond_signal(&pool->notEmpty);
    }

    pthread_mutex_destroy(&pool->mutexBusy);
    pthread_mutex_destroy(&pool->mutexPool);
    pthread_cond_destroy(&pool->notEmpty);
    pthread_cond_destroy(&pool->notFull);

    //释放堆内存
    if(pool->taskQ)
    {
        free(pool->taskQ);
        pool->taskQ=NULL;
    }
    if(pool->threadIDs)
    {
        free(pool->threadIDs);
        pool->threadIDs=NULL;
    }
    free(pool);
    pool=NULL;

    return 0;
}