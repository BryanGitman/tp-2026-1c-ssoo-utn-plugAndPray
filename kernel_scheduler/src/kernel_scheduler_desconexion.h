#ifndef KERNEL_SCHEDULER_DESCONEXION_H_
#define KERNEL_SCHEDULER_DESCONEXION_H_

#include "utils/estructuras.h"

extern t_log* logger; 
extern pthread_mutex_t mutex_logger;

extern t_list *listaCPUsConectados;
extern pthread_mutex_t mutexCPUsConectados;

extern t_list *listaIOs;
extern pthread_mutex_t mutexListaIOs;

t_io* buscar_io_por_socket(int socket);
t_cpu_scheduler* buscar_cpu_por_socket_peticiones(int socket);
t_cpu_scheduler* buscar_cpu_por_socket_interrupciones(int socket); 

void manejar_desconexion_io(int socket);
void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);
void destruir_io(void *elem);

#endif