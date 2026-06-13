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

typedef enum {
    ALGORITMO_WORST_FIT,
    ALGORITMO_BEST_FIT,
} tipo_algoritmo;

extern sem_t sePuedeCompactar;
extern uint32_t tamanio_total_libre;

t_segmento* buscar_segmento_por_id(t_list* tabla_segmentos, int id_segmento);
t_hueco* buscar_hueco(uint32_t tamanio, uint32_t (*cond)(uint32_t, uint32_t));

void mem_alloc(t_contexto_ejecucion* contexto, uint32_t id_segmento, uint32_t tamanio, t_config* cfg);
void* compactar_memoria(int delay_compactacion);

#endif