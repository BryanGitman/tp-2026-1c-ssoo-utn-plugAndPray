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
pthread_mutex_t mutexCPUsConectados= PTHREAD_MUTEX_INITIALIZER;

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

void leer_memoria(int sock)
{
    t_list* campos = recibir_paquete(sock);
    if (!campos || list_size(campos) < 2) {
        loggear_error(logger, &mutex_logger, "Leer paquete mal formado");
        if (campos) list_destroy_and_destroy_elements(campos, free);
        return;
    }

    uint32_t dir_local = *(uint32_t*) list_get(campos, 0);
    uint32_t tamanio   = *(uint32_t*) list_get(campos, 1);
    list_destroy_and_destroy_elements(campos, free);

    if (dir_local + tamanio > tamanio_memoria) {
        loggear_error(logger, &mutex_logger,
            "lectura de stick: rango invalido dir=%u tam=%u (mem=%u)",
            dir_local, tamanio, tamanio_memoria);
        t_paquete* resp = crear_paquete();
        resp->codigo_operacion = OP_LEIDO;
        uint32_t cero = 0;
        uint8_t sin_datos = 0;
        agregar_a_paquete(resp, &cero, sizeof(cero));      // tamaño leido = 0
        agregar_a_paquete(resp, &sin_datos, 0);            // campo vacio, tamanio 0
        enviar_paquete(resp, sock);
        eliminar_paquete(resp);
        return;
    }
    
    void* datos = malloc(tamanio);
    pthread_mutex_lock(&mutex_memoria);
    memcpy(datos, (uint8_t*)memoria + dir_local, tamanio);
    pthread_mutex_unlock(&mutex_memoria);
    
    t_paquete* resp = crear_paquete();
    resp->codigo_operacion = OP_LEIDO;
    agregar_a_paquete(resp, &tamanio, sizeof(tamanio));
    agregar_a_paquete(resp, datos, tamanio);
    enviar_paquete(resp, sock);
    eliminar_paquete(resp);
    free(datos);

    loggear_info(logger, &mutex_logger, "## Lectura de %u bytes", tamanio);
}

void escribir_memoria(int sock)
{
    t_list* campos = recibir_paquete(sock);
    if (!campos || list_size(campos) < 3) {
        loggear_error(logger, &mutex_logger, "Escribir paquete mal formado");
        if (campos) list_destroy_and_destroy_elements(campos, free);
        return;
    }

    uint32_t dir_local = *(uint32_t*) list_get(campos, 0);
    uint32_t tamanio   = *(uint32_t*) list_get(campos, 1);
    void*    datos     =               list_get(campos, 2);

    uint8_t ok = 1;
    if (dir_local + tamanio > tamanio_memoria) {
        loggear_error(logger, &mutex_logger,
            "OP_ESCRIBIR_STICK: rango invalido dir=%u tam=%u (mem=%u)",
            dir_local, tamanio, tamanio_memoria);
        ok = 0;
    } else {
        pthread_mutex_lock(&mutex_memoria);
        memcpy((uint8_t*)memoria + dir_local, datos, tamanio);
        pthread_mutex_unlock(&mutex_memoria);
        loggear_info(logger, &mutex_logger, "## Escritura de %u bytes", tamanio);
    }

    list_destroy_and_destroy_elements(campos, free);

    t_paquete* resp = crear_paquete();
    resp->codigo_operacion = OP_ESCRITO;
    agregar_a_paquete(resp, &ok, sizeof(ok));
    enviar_paquete(resp, sock);
    eliminar_paquete(resp);
}

