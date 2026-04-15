#include <kernel_memory_estructuras.h>
#include <commons/collections/list.h>
#include <commons/log.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdlib.h>
#include <unistd.h>
#include <utils/protocolo.h>
#include <utils/hello.h>

t_list *listaCPUsConectados;
pthread_mutex_t mutexCPUsConectados;

t_list *listaSticks;
pthread_mutex_t mutexListaSticks;

t_cpu* buscar_cpu_por_socket(int socket) {
    t_cpu* resultadoC = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexCPUsConectados); //bloqueo para que no se agreguen cpus mientras buscamos
    for (int i = 0; i < list_size(listaCPUsConectados); ++i) { //recorro todos los cpus conectados
        t_cpu* c = list_get(listaCPUsConectados, i); 
        if (c->socket == socket) { resultadoC = c; break; } //si el cpu tiene el socket que busco sigo
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    return resultadoC;
}

t_stick* buscar_stick_por_socket(int socket) {
    t_stick* resultadoS = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexListaSticks); //bloqueo para que no se agreguen sticks mientras buscamos
    for (int i = 0; i < list_size(listaSticks); ++i) { //recorro todos los sticks conectados
        t_stick* s = list_get(listaSticks, i); 
        if (s->socket == socket) { resultadoS = s; break; } //si el stick tiene el socket que busco sigo
    }
    pthread_mutex_unlock(&mutexListaSticks);
    return resultadoS;
}

void manejar_desconexion_cpu(int socket) {
    t_cpu* cpu = buscar_cpu_por_socket(socket);
    
    if (!cpu) {
        log_warning(logger, "CPU con socket %d no encontrado", socket);
        return;
    }

    pthread_mutex_lock(&mutexCPUsConectados);
    
    log_info(logger, "Se desconecta el CPU %d",cpu->id);
    
    // Remover de la lista
    list_remove_element(listaCPUsConectados, cpu);
    
    pthread_mutex_unlock(&mutexCPUsConectados);
    
    // Liberar memoria
    free(cpu);
}

void manejar_desconexion_stick(int socket) {
    t_stick* stick = buscar_stick_por_socket(socket);
    
    if (!stick) {
        log_warning(logger, "Stick con socket %d no encontrado", socket);
        return;
    }

    pthread_mutex_lock(&mutexListaSticks);
    
    log_info(logger, "Se desconecta la Memory Stick de %d bytes", stick->size);
    
    // Remover de la lista
    list_remove_element(listaSticks, stick);
    
    pthread_mutex_unlock(&mutexListaSticks);
    
    // Liberar memoria
    free(stick);
}

void destruir_cpu(void *elem) {
    if (!elem) return;

    t_cpu *c = (t_cpu *)elem;

    // Cerrar socket si está abierto
    if (c->socket > 0) {
        shutdown(c->socket, SHUT_RDWR);
        close(c->socket);
        c->socket = -1;
    }


    free(c);
}

void destruir_stick(void *elem) {
    if (!elem) return;

    t_stick *s = (t_stick *)elem;

    // Cerrar socket si está abierto
    if (s->socket > 0) {
        shutdown(s->socket, SHUT_RDWR);
        close(s->socket);
        s->socket = -1;
    }


    free(s);
}