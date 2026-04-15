#ifndef KERNEL_MEMORY_ESTRUCTURAS_H_
#define KERNEL_MEMORY_ESTRUCTURAS_H_

#include "utils/estructuras.h"
t_list *listaCPUsConectados;
pthread_mutex_t mutexCPUsConectados;

t_list *listaSticks;
pthread_mutex_t mutexListaSticks;

t_stick* buscar_stick_por_socket(int socket);
t_cpu* buscar_cpu_por_socket(int socket);

void manejar_desconexion_stick(int socket);
void manejar_desconexion_cpu(int socket);

void destruir_cpu(void *elem);
void destruir_stick(void *elem);

#endif //KERNEL_MEMORY_ESTRUCTURAS_H_