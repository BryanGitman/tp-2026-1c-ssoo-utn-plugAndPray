// Biblioteca para guardar las estructuras y variables globales del scheduler
#ifndef KERNEL_SCHEDULER_ESTRUCTURAS_H_
#define KERNEL_SCHEDULER_ESTRUCTURAS_H_

// Bibliotecas estandar
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <netdb.h>

// Bibliotecas commons
#include <commons/log.h>
#include <commons/config.h>
#include <commons/collections/list.h>
#include <commons/collections/dictionary.h>

//Estructuras
struct io {
    int socket;       
    uint32_t tipo;       
};
typedef struct io t_io;

struct cpu {
    int socket;       
    uint32_t id;       
};
typedef struct cpu t_cpu;

#endif