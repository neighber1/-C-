#ifndef _THREADPOOL_H
#define _THREADPOOL_H

typedef struct Threadpool Threadpool; 
//创建线程池并初始化
Threadpool* threadpoolCreate(int min,int max,int queueCapacity);   
//销毁线程池
int threadPoolDestroy(Threadpool* pool);
//给线程池添加任务
void threadPoolAdd(Threadpool* pool,void (*func)(void*),void* arg);
//获取线程池正在工作的线程数
int threadPoolBusyNum(Threadpool* pool);
//获取线程池活着的线程数
int threadPoolAliveNum(Threadpool* pool);
//工作函数
void* worker(void* arg);
//管理者函数
void* manager(void* arg);
//线程退出函数，把threadIDS[]置零
void threadExit(Threadpool* pool);
#endif