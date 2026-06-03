#include <kernel_memory_fc.h>
#include <commons/collections/list.h>
#include <commons/log.h>
#include <stdlib.h>
#include <unistd.h>
#include <utils/protocolo.h>
#include <utils/hello.h>
#include <stdio.h>
#include <commons/string.h>
//no tan basics
t_list *listaCPUsConectados;
pthread_mutex_t mutexCPUsConectados;

t_list *listaSticks;
pthread_mutex_t mutexListaSticks;

t_list *listaContextos;
pthread_mutex_t mutexListaContextos;

t_list *listaPathsXPID;
pthread_mutex_t mutexListaPathsXPID;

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
    for (int i = 0; i < list_size(listaSticks); ++i) { //recorro todos los sticks conectados
        t_stick* s = list_get(listaSticks, i); 
        if (s->socket == socket) { resultadoS = s; break; } //si el stick tiene el socket que busco sigo
    }
    return resultadoS;
}

void manejar_desconexion_cpu(int socket) {
    pthread_mutex_lock(&mutexCPUsConectados);
    if (!listaCPUsConectados) {
        pthread_mutex_unlock(&mutexCPUsConectados);
        return;
    }//antes de buscar, verifica si la lista existe 
    //(si se desconecta km con ctrl c, un hilo puede que este manejando la desconexión)
    pthread_mutex_unlock(&mutexCPUsConectados);
    t_cpu* cpu = buscar_cpu_por_socket(socket); //el list size 
    
    if (!cpu) {
        loggear_warning(logger, &mutex_logger, "CPU con socket %d no encontrado", socket);
        return;
    }
    
    loggear_info(logger, &mutex_logger, "Se desconecta el CPU %d",cpu->id);

    // Remover de la lista
    pthread_mutex_lock(&mutexCPUsConectados);
    list_remove_element(listaCPUsConectados, cpu);
    
    pthread_mutex_unlock(&mutexCPUsConectados);
    
    // Liberar memoria
    free(cpu);
}

void manejar_desconexion_stick(int socket) {
    pthread_mutex_lock(&mutexListaSticks);
    if (!listaSticks) {
        pthread_mutex_unlock(&mutexListaSticks);
        return;
    } //idem arriba :p

    t_stick* stick = buscar_stick_por_socket(socket); 
    if (!stick) {
        loggear_warning(logger, &mutex_logger, "Stick con socket %d no encontrado", socket);
        return;
    }
    pthread_mutex_lock(&mutexListaSticks);

    loggear_info(logger, &mutex_logger, "Se desconecta la Memory Stick de %d bytes AYUDAAAAA", stick->size);
    list_remove_element(listaSticks, stick);

    pthread_mutex_unlock(&mutexListaSticks);

    // liberar porque todos merecemos ser felices
    free(stick->puerto);  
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

t_contexto_ejecucion* buscar_contexto_por_pid(uint32_t pid) {
    t_contexto_ejecucion* unContexto = NULL; //almacena el resultado de la busqueda
    pthread_mutex_lock(&mutexListaContextos); //bloqueo para que no se agreguen contextos mientras buscamos
    for (int i = 0; i < list_size(listaContextos); ++i) { //recorro todos los contextos conectados
        t_contexto_ejecucion* c = list_get(listaContextos, i); 
        if (c->pid == pid) { unContexto = c; break; } //si el contextos tiene el socket que busco sigo
    }
    pthread_mutex_unlock(&mutexListaContextos);
    return unContexto;

}

char* buscar_path_por_pid(uint32_t pid) {
    char* resultado = NULL;
    pthread_mutex_lock(&mutexListaPathsXPID);
    for (int i = 0; i < list_size(listaPathsXPID); ++i) {
        t_proceso* proceso = list_get(listaPathsXPID, i);
        if (proceso->pid == pid) {
            resultado = proceso->path_instrucciones;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaPathsXPID);
    return resultado;
}

t_proceso* buscar_proceso_por_pid(uint32_t pid) {
    t_proceso* resultado = NULL;
    pthread_mutex_lock(&mutexListaPathsXPID);
    for (int i = 0; i < list_size(listaPathsXPID); ++i) {
        t_proceso* proceso = list_get(listaPathsXPID, i);
        if (proceso->pid == pid) {
            resultado = proceso;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaPathsXPID);
    return resultado;
}

t_segmento *buscar_segmento_por_id(t_list* tabla_segmentos, uint32_t id_segmento) {
    t_segmento* resultado = NULL;
    for (int i = 0; i < list_size(tabla_segmentos); ++i) {
        t_segmento* seg = list_get(tabla_segmentos, i);
        if (seg->id == id_segmento) {
            resultado = seg;
            break;
        }
    }
    return resultado;
}

t_contexto_ejecucion* crear_contexto_inicializado(uint32_t pid){
    //crea, inicializa los registros en 0 y agrega a la lista el contexto 
    t_contexto_ejecucion* unContexto = malloc(sizeof(t_contexto_ejecucion));
    unContexto->pid=pid;
    unContexto->registros = malloc(sizeof(t_registros));
    unContexto->tabla_segmentos = list_create();
    inicializar_registros(unContexto);
    //(?) se inicializa la tabla de segmentos ?
    pthread_mutex_lock(&mutexListaContextos);
    list_add(listaContextos,unContexto);
    pthread_mutex_unlock(&mutexListaContextos);
    //(?) existe el caso que pidan contexto que ya está creado en base al PID ?
    return unContexto;
}

void inicializar_registros(t_contexto_ejecucion* unContexto){
    unContexto->registros->PC=0;
    unContexto->registros->AX=0;
    unContexto->registros->BX=0;
    unContexto->registros->CX=0;
    unContexto->registros->DX=0;
    unContexto->registros->EAX=0;
    unContexto->registros->EBX=0;
    unContexto->registros->ECX=0;
    unContexto->registros->EDX=0;
    unContexto->registros->SI=0;
    unContexto->registros->DI=0;
}

void* serializar_contexto(t_contexto_ejecucion* unContexto, int* size) {
    int cant_segmentos = list_size(unContexto->tabla_segmentos);
    *size = sizeof(uint32_t)//pid
             + sizeof(t_registros)//registros
             + sizeof(int)//cantidad de segmentos
             + sizeof(t_segmento) * cant_segmentos;//segmentos
    void* buffer = malloc(*size);
    int offset = 0;

    //pid
    memcpy(buffer + offset, &unContexto->pid, sizeof(uint32_t));
    offset += sizeof(uint32_t);

    //registros
    memcpy(buffer + offset, unContexto->registros, sizeof(t_registros));
    offset += sizeof(t_registros);

    //cantidad de segmentos
    memcpy(buffer + offset, &cant_segmentos, sizeof(int));
    offset += sizeof(int);

    //cada segmento
    for (int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = list_get(unContexto->tabla_segmentos, i);
        memcpy(buffer + offset, seg, sizeof(t_segmento));
        offset += sizeof(t_segmento);
    }
    return buffer;
}

void enviar_contexto(t_contexto_ejecucion* unContexto, int sock) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_CONTEXTO;

    agregar_a_paquete(p, &unContexto->pid, sizeof(uint32_t));
    agregar_a_paquete(p, unContexto->registros, sizeof(t_registros));

    int cant_segmentos = list_size(unContexto->tabla_segmentos);
    agregar_a_paquete(p, &cant_segmentos, sizeof(int));

    for (int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = list_get(unContexto->tabla_segmentos, i);
        agregar_a_paquete(p, seg, sizeof(t_segmento));
    }

    int cant_sticks = list_size(unContexto->tabla_sticks);
    agregar_a_paquete(p, &cant_sticks, sizeof(int));

    for (int i = 0; i < cant_sticks; i++) {
        t_stick* stick = list_get(unContexto->tabla_sticks, i);
        agregar_a_paquete(p, stick, sizeof(t_stick));
    }

    enviar_paquete(p, sock);
    loggear_info(logger, &mutex_logger, "Contexto enviado a CPU (PID:%u)", unContexto->pid);
    eliminar_paquete(p);
}

void eliminar_contexto(t_contexto_ejecucion* unContexto) {
    if (!unContexto) return;
    free(unContexto->registros);
    list_destroy_and_destroy_elements(unContexto->tabla_segmentos, free);
    free(unContexto);
}

void actualizar_contexto_por_pid(uint32_t pid, t_list* campos, int sock, int index_contexto) {
    t_registros* registros = malloc(sizeof(t_registros));
    memcpy(registros, list_get(campos, index_contexto), sizeof(t_registros));

    int cant_segmentos = *(int*) list_get(campos, index_contexto + 1);

    if ((3 + cant_segmentos) > list_size(campos)) {
        loggear_error(logger, &mutex_logger, "cant_segmentos inválido: %d", cant_segmentos);
        free(registros);
        return;
    }

    // Reconstruir tabla de segmentos
    t_list* tabla_segmentos = list_create();
    for (int i = 0; i < cant_segmentos; i++) {
        t_segmento* seg = malloc(sizeof(t_segmento));
        memcpy(seg, list_get(campos, index_contexto + 2 + i), sizeof(t_segmento));
        list_add(tabla_segmentos, seg);
    }

    // Armar contexto nuevo
    t_contexto_ejecucion* contextoNuevo = malloc(sizeof(t_contexto_ejecucion));
    contextoNuevo->pid             = pid;
    contextoNuevo->registros       = registros;
    contextoNuevo->tabla_segmentos = tabla_segmentos;

    t_contexto_ejecucion* contextoViejo = buscar_contexto_por_pid(pid); // busca con su propio lock
    if (contextoViejo) {
        pthread_mutex_lock(&mutexListaContextos);   // ahora sí, lock para modificar
        list_remove_element(listaContextos, contextoViejo);
        list_add(listaContextos, contextoNuevo);
        pthread_mutex_unlock(&mutexListaContextos);
        eliminar_contexto(contextoViejo);           // free fuera del lock
    } else {
        loggear_warning(logger, &mutex_logger, "Contexto para PID %u no existía, creando nuevo", pid);
        pthread_mutex_lock(&mutexListaContextos);
        list_add(listaContextos, contextoNuevo);
        pthread_mutex_unlock(&mutexListaContextos);
    }

    loggear_info(logger, &mutex_logger, "Contexto actualizado para PID=%d", pid);

    //avisar a scheduler que el contexto fue actualizado
    int op_avisar = OP_CONTEXTO_ACTUALIZADO;
    send(sock, &op_avisar, sizeof(op_avisar), 0);
}

t_list* cargar_instrucciones(const char* path) {
    t_list* instrucciones = list_create();
    FILE* archivo = fopen(path, "r");
    if (!archivo) {
        loggear_error(logger, &mutex_logger, "No se pudo abrir %s", path);
        return instrucciones;
    }

    char* buffer = NULL;
    size_t len = 0;
    while (getline(&buffer, &len, archivo) != -1) {
        //saltar comentarios y líneas vacías
        if (strcmp(buffer, "\n") == 0 || strncmp(buffer, "--", 2) == 0)
            continue;
        int ultimo = strlen(buffer) - 1;
        if (ultimo >= 0 && buffer[ultimo] == '\n')
            buffer[ultimo] = '\0';
        list_add(instrucciones, strdup(buffer));
    }
    free(buffer); //getline reserva memoria, hay que liberarla
    fclose(archivo);
    return instrucciones;
}

void destruir_proceso(void* elem) {
    t_proceso* p = (t_proceso*) elem;
    free(p->path_instrucciones);
    list_destroy_and_destroy_elements(p->instrucciones, free);
    free(p);
}

char* buscar_instruccion_por_pid(uint32_t pid, uint32_t pc) {
    pthread_mutex_lock(&mutexListaPathsXPID);
    t_proceso* proceso = NULL;
    for (int i = 0; i < list_size(listaPathsXPID); i++) {
        t_proceso* p = list_get(listaPathsXPID, i);
        if (p->pid == pid) { proceso = p; break; }
    }
    char* instruccion = NULL;
    if (proceso && pc < list_size(proceso->instrucciones))
        instruccion = list_get(proceso->instrucciones, pc);
    pthread_mutex_unlock(&mutexListaPathsXPID);
    return instruccion;
}