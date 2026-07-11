#ifndef KERNEL_SCHEDULER_PLANIFICACION_H_
#define KERNEL_SCHEDULER_PLANIFICACION_H_

#include "utils/estructuras.h"

extern void* memoria;
extern uint32_t tamanio_memoria;
extern pthread_mutex_t mutex_memoria;

extern t_log* logger; 
extern pthread_mutex_t mutex_logger;

extern t_list *listaCPUsConectados;
extern pthread_mutex_t mutexCPUsConectados;
extern int peticiones_delay;

t_cpu* buscar_cpu_por_socket(int socket);

void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);

void leer_memoria(int sock);

void escribir_memoria(int sock);

#endif