// Biblioteca para guardar las estructuras y variables globales
#ifndef ESTRUCTURAS_H_
#define ESTRUCTURAS_H_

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
    uint32_t id;       
};
typedef struct io t_io;

struct cpu {
    int socket;       
    uint32_t id;  
    bool estaOcupada;
};
typedef struct cpu t_cpu;

struct stick {
    int socket;
    char* puerto;
    uint32_t size;       
};
typedef struct stick t_stick;


#endif