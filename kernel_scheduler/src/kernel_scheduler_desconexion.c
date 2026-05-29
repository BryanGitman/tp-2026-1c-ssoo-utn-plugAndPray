#include <kernel_scheduler_desconexion.h>
#include <commons/collections/list.h>
#include <commons/log.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdlib.h>
#include <unistd.h>
#include <utils/protocolo.h>
#include <utils/hello.h>

t_list* listaCPUsConectados = NULL;  // Lista de cpus conectados

//pthread_mutex_t mutexWorkersLibres;
pthread_mutex_t mutexCPUsConectados;

t_list *listaIOs;
pthread_mutex_t mutexListaIOs;

t_io* buscar_io_por_socket(int socket) {
    t_io* resultadoIO = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexListaIOs); //bloqueo para que no se agreguen ios mientras buscamos
    for (int i = 0; i < list_size(listaIOs); ++i) { //recorro todos los ios conectados
        t_io* io = list_get(listaIOs, i); 
        if (io->socket == socket) { resultadoIO = io; break; } //si el io tiene el socket que busco sigo
    }
    pthread_mutex_unlock(&mutexListaIOs);
    return resultadoIO;
}

t_cpu_scheduler* buscar_cpu_por_socket_peticiones(int socket) {
    pthread_mutex_lock(&mutexCPUsConectados);
    if (!listaCPUsConectados) {           // ← agregar esto
        pthread_mutex_unlock(&mutexCPUsConectados);
        return NULL;
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    t_cpu_scheduler* resultadoC = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexCPUsConectados); //bloqueo para que no se agreguen cpus mientras buscamos
    for (int i = 0; i < list_size(listaCPUsConectados); ++i) { //recorro todos los cpus conectados
        t_cpu_scheduler* c = list_get(listaCPUsConectados, i); 
        if (c->socket_peticiones == socket) { resultadoC = c; break; } //si el cpu tiene el socket que busco sigo
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    return resultadoC;
    
}

t_cpu_scheduler* buscar_cpu_por_socket_interrupciones(int socket) {
    t_cpu_scheduler* resultadoC = NULL;
    pthread_mutex_lock(&mutexCPUsConectados);
    for (int i = 0; i < list_size(listaCPUsConectados); ++i) {
        t_cpu_scheduler* c = list_get(listaCPUsConectados, i);
        if (c->socket_interrupciones == socket) { resultadoC = c; break; }
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    return resultadoC;
}

void manejar_desconexion_io(int socket)
{
    loggear_info(logger, &mutex_logger,
             "## Se detecta desconexión del IO (socket=%d)",
             socket);

    t_io* io = buscar_io_por_socket(socket);

    if (!io) {
        loggear_warning(logger, &mutex_logger,
                    "## No hay IO asociada al socket %d",
                    socket);
        return;
    }

    char *nombreTipo = NULL;

    switch(io->tipo) {
        case OP_TIPO_SLEEP:
            nombreTipo = "SLEEP";
            break;
        case OP_TIPO_STDIN:
            nombreTipo = "STDIN";
            break;
        case OP_TIPO_STDOUT:
            nombreTipo = "STDOUT";
            break;
        default:
            nombreTipo = "DESCONOCIDO";
            break;
    }

    loggear_info(logger, &mutex_logger, "## Se desconecta la IO %s", nombreTipo);

    pthread_mutex_lock(&mutexListaIOs);

    // Remover de la lista
    list_remove_element(listaIOs, io);
    
    pthread_mutex_unlock(&mutexListaIOs);
    
    // Liberar memoria
    free(io);
}

void manejar_desconexion_cpu(int socket) {
    t_cpu_scheduler* cpu = buscar_cpu_por_socket_peticiones(socket);
    if (!cpu)
        cpu = buscar_cpu_por_socket_interrupciones(socket);
    
    if (!cpu) {
        loggear_warning(logger, &mutex_logger, "CPU con socket %d no encontrado", socket);
        return;
    }
    
    pthread_mutex_lock(&mutexCPUsConectados);
    
    /* Si estaba ejecutando una query PENSAR PARA PROCESOS
    if (worker->ejecutando != NULL) {
        t_query* q = worker->ejecutando;
        
        loggear_info(logger, &mutex_logger, 
                 "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d",
                 worker->id, q->qid, list_size(listaCPUsConectados) - 1);
        
        // Mover query a EXIT
        q->estadoActual = EXIT;
        q->workerAsignado = NULL;
        
        // Notificar al Query Control (opcional)
        // send(q->socket, &error_msg, ...);
        enviar_fin_query(q, "Cancelada por desconexion del Worker");
        
    } else {*/
        loggear_info(logger, &mutex_logger, "## Se desconecta el CPU %d", cpu->id);
    //}
    
    // Remover de la lista
    list_remove_element(listaCPUsConectados, cpu);
    
    pthread_mutex_unlock(&mutexCPUsConectados);
    
    // Liberar memoria
    free(cpu);
}

void destruir_cpu(void *elem) {
    if (!elem) return;

    t_cpu_scheduler *c = (t_cpu_scheduler *)elem;

    // Cerrar socket si está abierto 
    // CHEQUEAR DESCONEXIONES CUANDO PODAMOS PENSAR BIEN YA NO DAMOS MAS
    if (c->socket_peticiones > 0) {
        shutdown(c->socket_peticiones, SHUT_RDWR);
        close(c->socket_peticiones);
        c->socket_peticiones = -1;
    }

    free(c);
}

void destruir_io(void *elem) {
    if (!elem) return;

    t_io *i = (t_io *)elem;

    // Cerrar socket si está abierto
    if (i->socket > 0) {
        shutdown(i->socket, SHUT_RDWR);
        close(i->socket);
        i->socket = -1;
    }

    free(i);
}