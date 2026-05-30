#include <memory_stick_fc.h>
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

void manejar_desconexion_cpu(int socket) {
    pthread_mutex_lock(&mutexCPUsConectados);
    if (!listaCPUsConectados) {
        pthread_mutex_unlock(&mutexCPUsConectados);
        return;
    }
    pthread_mutex_unlock(&mutexCPUsConectados);
    t_cpu* cpu = buscar_cpu_por_socket(socket);
    
    if (!cpu) {
        if (logger)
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
    if (logger)
        loggear_info(logger, &mutex_logger, 
                 "## Se desconecta el CPU %d",
                 cpu->id);  
    //}
    
    // Remover de la lista
    list_remove_element(listaCPUsConectados, cpu);
    
    pthread_mutex_unlock(&mutexCPUsConectados);
    
    // Liberar memoria
    free(cpu);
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

