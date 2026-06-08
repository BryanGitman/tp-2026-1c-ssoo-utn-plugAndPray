#ifndef MANEJO_MEMORIA_H_
#define MANEJO_MEMORIA_H_
#include <pthread.h>
#include <semaphore.h>

#include "utils/estructuras.h"

extern t_list *tablaGeneralSegmentos;
extern pthread_mutex_t mutexTablaGeneralSegmentos;

extern t_list *tablaHuecosLibres;
extern pthread_mutex_t mutexTablaHuecosLibres;

struct segmentoMem {
    uint32_t pid;
    uint32_t id;
    uint32_t base;
    uint32_t limite;
};
typedef struct segmentoMem t_segmentoMem;

struct hueco {
    uint32_t base;
    uint32_t limite;
};
typedef struct hueco t_hueco;

void mem_alloc(uint32_t pid, uint32_t id_segmento, uint32_t tamanio);

#endif