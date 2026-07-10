#ifndef MANEJO_MEMORIA_H_
#define MANEJO_MEMORIA_H_
#include <pthread.h>
#include <semaphore.h>

#include "utils/estructuras.h"
#include "utils/hello.h"
#include "kernel_memory_fc.h"

extern uint32_t size_block_swap;
extern uint32_t size_swap;

extern t_list *tablaGeneralSegmentos;
extern pthread_mutex_t mutexTablaGeneralSegmentos;

extern t_list *tablaHuecosLibres;
extern pthread_mutex_t mutexTablaHuecosLibres;

extern t_list *tablaProcesosSwap;
extern pthread_mutex_t mutexTablaProcesosSwap;

extern t_list *binarioSwap; //bool
extern pthread_mutex_t mutexBinarioSwap;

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

struct segmentoSwap {
    uint32_t id; // del segmento
    uint32_t limite; //tamaño del segmento
    t_list* bloques; //contiene el número de los bloques que ocupan el segment, puede ser que tam_seg>tam_bloque
};
typedef struct segmentoSwap t_segmentoSwap;

struct procesoSwap{
    uint32_t pid;
    t_list* segmentos; //t_segmentoSwap
};
typedef struct procesoSwap t_procesoSwap;

typedef enum {
    ALGORITMO_WORST_FIT,
    ALGORITMO_BEST_FIT,
} tipo_algoritmo;

extern sem_t sePuedeCompactar;
extern uint32_t tamanio_total_libre;
extern pthread_mutex_t mutexTamanioTotalLibre;

extern sem_t swapListo;
extern void* respuesta_swap;
extern pthread_mutex_t mutexRespuestaSwap;

t_segmentoMem* buscar_segmentoMem_por_id(t_list* tabla_segmentos, uint32_t id_segmento, uint32_t pid);
t_hueco* buscar_hueco(t_list* tabla_huecos, uint32_t tamanio, uint32_t (*cond)(uint32_t, uint32_t));
bool ordenar_por_base(void* a, void* b);

bool mem_alloc(t_contexto_ejecucion* contexto, uint32_t id_segmento, uint32_t tamanio);
void* compactar_memoria(int delay_compactacion);
void mover_segmento(t_segmentoMem* segmento, uint32_t nueva_base);
void actualizar_segmento_contexto(t_segmentoMem* segmento, uint32_t nueva_base);

void* leer_memoria(t_segmentoMem* segmento);
void escribir_memoria(t_segmentoMem* segmento, void* buffer);

void mem_free(t_contexto_ejecucion* contexto, uint32_t id_segmento);

void suspender_proceso(uint32_t pid, int socket_swap);
void desuspender_proceso(uint32_t pid, int socket_swap);
bool pseudo_alloc(t_segmentoMem* segmento, t_list* tabla_segmentos, t_list* tabla_huecos, uint32_t tamanio_libre);

void destruir_segmentoSwap(void *elem);
void destruir_procesoSwap(void* elem);
#endif