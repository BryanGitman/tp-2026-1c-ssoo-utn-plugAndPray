#ifndef KERNEL_SCHEDULER_PLANIFICACION_H_
#define KERNEL_SCHEDULER_PLANIFICACION_H_

#include "utils/estructuras.h"
t_list *listaCPUsConectados;
pthread_mutex_t mutexCPUsConectados;

t_list *listaIOs;
pthread_mutex_t mutexListaIOs;

t_io* buscar_io_por_socket(int socket);
t_cpu* buscar_cpu_por_socket(int socket);

void manejar_desconexion_io(int socket);
void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);
void destruir_io(void *elem);

#endif