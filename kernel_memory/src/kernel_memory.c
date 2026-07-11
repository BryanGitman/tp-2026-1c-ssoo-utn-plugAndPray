#include <utils/hello.h> //tiene iniciar_servidor, esperar_cliente, recibir_operacion
#include <pthread.h>
#include <signal.h>
#include <string.h>
#include <commons/string.h>

#include <utils/estructuras.h>
#include <kernel_memory_fc.h>
#include <manejo_memoria.h>

t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

int fd_servidor;
t_config *cfg = NULL;

int socket_scheduler_peticiones = -1;
int socket_scheduler_avisos     = -1;

uint32_t tamanio_memoria = 0;
uint32_t size_swap       = 0;
uint32_t size_block_swap = 0;
int socket_swap = -1;

static int correr = 1;
static pthread_mutex_t mutex_cerrar = PTHREAD_MUTEX_INITIALIZER;
static int ya_cerrado = 0;

static char* scripts_basepath = NULL;
static int delay_instruccion = 0;

pthread_mutex_t mutex_correr = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_sockets_scheduler = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t mutex_fd_servidor = PTHREAD_MUTEX_INITIALIZER;

int hilos_activos = 0;
pthread_mutex_t mutex_hilos_activos = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t cond_hilos_activos = PTHREAD_COND_INITIALIZER;

static int cerrando_por_bsod = 0; 

static int seguir_corriendo() {
    pthread_mutex_lock(&mutex_correr);
    int val = correr;
    pthread_mutex_unlock(&mutex_correr);
    return val;
}

void cerrar_servidor()
{
    loggear_info(logger, &mutex_logger, "Cerrando servidor..");
    pthread_mutex_lock(&mutex_cerrar);
    if (ya_cerrado) {
        pthread_mutex_unlock(&mutex_cerrar);
        return;
    }
    ya_cerrado = 1;
    pthread_mutex_unlock(&mutex_cerrar);

    pthread_mutex_lock(&mutex_correr);
    correr = 0; 
    pthread_mutex_unlock(&mutex_correr);
    
    pthread_mutex_lock(&mutex_sockets_scheduler);
    int fd_pet = socket_scheduler_peticiones;
    int fd_avi = socket_scheduler_avisos;
    socket_scheduler_peticiones = -1;
    socket_scheduler_avisos = -1;
    pthread_mutex_unlock(&mutex_sockets_scheduler);

    if (fd_pet > 0) { shutdown(fd_pet, SHUT_RDWR); close(fd_pet); }
    if (fd_avi > 0) { shutdown(fd_avi, SHUT_RDWR); close(fd_avi); }

    if (socket_swap > 0) {
        shutdown(socket_swap, SHUT_RDWR);
        close(socket_swap);
        socket_swap = -1;
    }
    pthread_mutex_lock(&mutexRespuestaSwap);
    free(respuesta_swap);
    respuesta_swap = NULL;
    pthread_mutex_unlock(&mutexRespuestaSwap);
    
    //destruir semáforos
    if(&swapListo) sem_destroy(&swapListo);
    if(&sePuedeCompactar) sem_destroy(&sePuedeCompactar);

    pthread_mutex_lock(&mutexListaSticks);
    if (listaSticks) {
        for (int i = 0; i < list_size(listaSticks); i++) {
            t_stick* s = list_get(listaSticks, i);
            if (s->socket > 0) {
                shutdown(s->socket, SHUT_RDWR);
                close(s->socket);
                s->socket = -1;
            }
        }
    }
    pthread_mutex_unlock(&mutexListaSticks);

    pthread_mutex_lock(&mutexCPUsConectados);
    if (listaCPUsConectados) {
        for (int i = 0; i < list_size(listaCPUsConectados); i++) {
            t_cpu* c = list_get(listaCPUsConectados, i);
            if (c->socket > 0) {
                shutdown(c->socket, SHUT_RDWR);
                close(c->socket);
                c->socket = -1;
            }
        }
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    //destruir hilos
    pthread_mutex_lock(&mutex_hilos_activos);
    while (hilos_activos > 0) {
        pthread_cond_wait(&cond_hilos_activos, &mutex_hilos_activos);
    }
    pthread_mutex_unlock(&mutex_hilos_activos);

    //destruir listas
    pthread_mutex_lock(&mutexCPUsConectados);
    if (listaCPUsConectados) {
        list_destroy_and_destroy_elements(listaCPUsConectados, free);
        listaCPUsConectados = NULL;
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    pthread_mutex_lock(&mutexListaSticks);
    if (listaSticks) {
        list_destroy_and_destroy_elements(listaSticks, destruir_stick);
        listaSticks = NULL;
    }
    pthread_mutex_unlock(&mutexListaSticks);

    pthread_mutex_lock(&mutexListaContextos);
    if (listaContextos){
        list_destroy_and_destroy_elements(listaContextos, eliminar_contexto);
        listaContextos = NULL;
    }
    pthread_mutex_unlock(&mutexListaContextos);

    pthread_mutex_lock(&mutexListaPathsXPID);
    if (listaPathsXPID){
        list_destroy_and_destroy_elements(listaPathsXPID, destruir_proceso);
        listaPathsXPID = NULL;
    }
    pthread_mutex_unlock(&mutexListaPathsXPID);

    pthread_mutex_lock(&mutexTablaGeneralSegmentos);
    if(tablaGeneralSegmentos){
        list_destroy_and_destroy_elements(tablaGeneralSegmentos, free);
        tablaGeneralSegmentos = NULL;
    }
    pthread_mutex_unlock(&mutexTablaGeneralSegmentos);

    pthread_mutex_lock(&mutexTablaHuecosLibres);
    if(tablaHuecosLibres){
        list_destroy_and_destroy_elements(tablaHuecosLibres, free);
        tablaHuecosLibres = NULL;
    }
    pthread_mutex_unlock(&mutexTablaHuecosLibres);

    pthread_mutex_lock(&mutexBinarioSwap);
    if(binarioSwap){
        list_destroy_and_destroy_elements(binarioSwap, free);
        binarioSwap = NULL;
    }
    pthread_mutex_unlock(&mutexBinarioSwap);

    pthread_mutex_lock(&mutexTablaProcesosSwap);
    if(tablaProcesosSwap){
        list_destroy_and_destroy_elements(tablaProcesosSwap, destruir_procesoSwap);
        tablaProcesosSwap = NULL;
    }
    pthread_mutex_unlock(&mutexTablaProcesosSwap);

    loggear_info(logger, &mutex_logger, "KERNEL MEMORY cerrado correctamente.");

    if (scripts_basepath) { free(scripts_basepath); scripts_basepath = NULL; }
    if (cfg)    { config_destroy(cfg); cfg = NULL; }

    if (logger) { 
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger); logger = NULL; 
        pthread_mutex_unlock(&mutex_logger);
    }
    
}

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <kernel_memory.config>\n", prog);
}

void sigint(int signum) {
    loggear_info(logger, &mutex_logger, "Cerrando KERNEL MEMORY por SIGINT...");
    pthread_mutex_lock(&mutex_correr);
    correr = 0;
    pthread_mutex_unlock(&mutex_correr);
    cerrar_servidor();
    exit(EXIT_SUCCESS);
}

void notificar_corrupcion(/*uint32_t pid*/) {
    pthread_mutex_lock(&mutex_sockets_scheduler);
    int sock_avisos = socket_scheduler_avisos;
    pthread_mutex_unlock(&mutex_sockets_scheduler);

    if (sock_avisos < 0) {
        loggear_error(logger, &mutex_logger, "No hay socket de avisos del Scheduler activo para notificar corrupcion");
        return;
    }
    int op = OP_ATENDER_CORRUPCION;
    cerrando_por_bsod = 1;
    send(socket_scheduler_avisos, &op, sizeof(op), 0);
    // Agregar paquete con PID si es necesario
}

// -----------------------------------------------------------------------
// Worker para OP_MEM_ALLOC: corre en un hilo aparte porque mem_alloc() puede
// disparar compactar_memoria(), que bloquea esperando OP_CPU_DESALOJADAS del
// Scheduler por el socket de peticiones. Ver comentario en el case OP_MEM_ALLOC.
// -----------------------------------------------------------------------
typedef struct {
    t_contexto_ejecucion* contexto;
    uint32_t id_segmento;
    uint32_t tamanio;
    uint32_t pid;
} t_mem_alloc_pendiente_args;

void* hilo_mem_alloc_con_compactacion(void* arg) {
    t_mem_alloc_pendiente_args* args = (t_mem_alloc_pendiente_args*) arg;

    bool asignado = mem_alloc(args->contexto, args->id_segmento, args->tamanio);

    t_paquete* resp = crear_paquete();
    resp->codigo_operacion = asignado ? OP_MEM_ALLOC_OK : OP_MEM_ALLOC_FAIL;
    agregar_a_paquete(resp, &args->pid, sizeof(uint32_t));
    enviar_paquete(resp, socket_scheduler_avisos);
    eliminar_paquete(resp);

    if (asignado)
        loggear_info(logger, &mutex_logger, "## PID: %d - Segmento Creado %d - Tamaño: %d",
                     args->pid, args->id_segmento, args->tamanio);

    free(args);
    return NULL;
}

// -----------------------------------------------------------------------
// Canal de PETICIONES del Scheduler:
// Atiende todo lo que el Scheduler le pide a Memory
// (crear proceso, stdout, stdin, recibir contexto actualizado, finalizar, ..)
// -----------------------------------------------------------------------
void* atender_cliente_scheduler_peticiones(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "Scheduler desconectado (peticiones, sock=%d)", sock);
            pthread_mutex_lock(&mutex_sockets_scheduler);
            socket_scheduler_peticiones = -1;
            pthread_mutex_unlock(&mutex_sockets_scheduler);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op) {
            case OP_ENVIAR_PROCESO_NUEVO:
            {
                //recibe el PID y el path del archivo de instrucciones
                t_list* valores = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(valores, 0);
                char* path_instrucciones = (char*) list_get(valores, 1);
                loggear_info(logger, &mutex_logger,"Recibo proceso nuevo PID=%d PATH=%s", pid, path_instrucciones);

                //lo agrego a la lista de paths por PID
                t_proceso *proceso = malloc(sizeof(t_proceso));
                proceso->pid = pid;

                char* path_completo;
                if (path_instrucciones[0] == '/' || path_instrucciones[0] == '\\') {
                    if (strstr(path_instrucciones, ".") != NULL)
                        path_completo = strdup(path_instrucciones);
                    else
                        path_completo = string_from_format("%s.txt", path_instrucciones);
                } 
                else {
                    char* sep = (string_ends_with(scripts_basepath, "/") || string_ends_with(scripts_basepath, "\\")) ? "" : "/";
                    if (strstr(path_instrucciones, ".") != NULL)
                        path_completo = string_from_format("%s%s%s", scripts_basepath, sep, path_instrucciones);
                    else
                        path_completo = string_from_format("%s%s%s.txt", scripts_basepath, sep, path_instrucciones);
                }
                proceso->path_instrucciones = path_completo;
                
                proceso->instrucciones = cargar_instrucciones(path_completo);

                if(list_is_empty(proceso->instrucciones)){
                    cerrar_servidor();
                    
                }

                pthread_mutex_lock(&mutexListaPathsXPID);
                list_add(listaPathsXPID, proceso);
                pthread_mutex_unlock(&mutexListaPathsXPID);

                list_destroy_and_destroy_elements(valores, free);

                loggear_info(logger, &mutex_logger, "## PID: %u - Proceso Creado", pid);
                t_paquete* op_avisar = crear_paquete();
                op_avisar->codigo_operacion = OP_CONTEXTO_CREADO;
                agregar_a_paquete(op_avisar, &pid, sizeof(uint32_t));
                enviar_paquete(op_avisar, sock);
                eliminar_paquete(op_avisar);
                break;
            }

            case OP_SOLICITAR_DATOS_STDOUT: {
                t_list* campos  = recibir_paquete(sock); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                int pid        = *(int*)  list_get(campos, 0);
                int dir_fisica = *(int*)  list_get(campos, 1);
                int tamanio    = *(int*)  list_get(campos, 2);
                
                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_DATOS_STDOUT;
                t_segmentoMem* pseudoSegmento = malloc(sizeof(t_segmentoMem));
                pseudoSegmento->base = dir_fisica;
                pseudoSegmento->limite = tamanio;
                char* contenido = (char*)leer_memoria(pseudoSegmento);
                int tamanioContenido = strlen(contenido) + 1;
                agregar_a_paquete(resp, &tamanioContenido, sizeof(int));
                agregar_a_paquete(resp, contenido, tamanioContenido);
                enviar_paquete(resp, sock); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                eliminar_paquete(resp);

                loggear_info(logger, &mutex_logger, "## PID: %d - Lectura - Dir. Física: %d - Tamaño: %d", pid, dir_fisica, tamanio);
                free(pseudoSegmento);
                free(contenido);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_SOLICITAR_ESCRITURA_STDIN: {
                t_list* campos  = recibir_paquete(sock); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                int pid         = *(int*)  list_get(campos, 0);
                int dir_fisica  = *(int*)  list_get(campos, 1);
                char* contenido = (char*)  list_get(campos, 2);

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_ESCRITURA_STDIN;
                t_segmentoMem* pseudoSegmento = malloc(sizeof(t_segmentoMem));
                pseudoSegmento->base = dir_fisica;
                pseudoSegmento->limite = strlen(contenido) + 1;
                escribir_memoria(pseudoSegmento, (void*) contenido);
                char* contenido_respuesta = string_from_format("OK, escribí %s", contenido);
                agregar_a_paquete(resp, contenido_respuesta, strlen(contenido_respuesta) + 1);
                enviar_paquete(resp, sock);
                eliminar_paquete(resp); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                free(pseudoSegmento);
                free(contenido);
                free(contenido_respuesta);
                loggear_info(logger, &mutex_logger, "## PID: %d - Escritura - Dir. Física: %d - Tamaño: %ld", pid, dir_fisica, strlen(contenido));
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_DEVOLVER_CONTEXTO: {
                t_list* campos = recibir_paquete(sock); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                if (!campos || list_size(campos) < 3) {
                    loggear_error(logger, &mutex_logger, "Paquete OP_DEVOLVER_CONTEXTO inválido");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }

                // Deserializar campos
                uint32_t pid = *(uint32_t*) list_get(campos, 0);

                actualizar_contexto_por_pid(pid, campos, sock, 1); //index_contexto=1 porque el contexto empieza en el índice 1 del paquete

                list_destroy_and_destroy_elements(campos, free);

                break;
            }

            case OP_FINALIZAR_PROCESO: {
                t_list* campos = recibir_paquete(sock); //aca cambio el socket_scheduler por el sock porque
                //con el primero, si alguna otra parte del codigo toca el socket_scheduler ya que este es global, 
                //esto generara que se envie mal la info
                int pid = *(int*) list_get(campos, 0);
                loggear_info(logger, &mutex_logger, "PID: %d - Finalizar Proceso", pid);

                // buscar_contexto_por_pid ya toma su propio mutex internamente
                t_contexto_ejecucion* contexto = buscar_contexto_por_pid(pid);
                pthread_mutex_lock(&mutexListaContextos);
                list_remove_element(listaContextos, contexto);
                pthread_mutex_unlock(&mutexListaContextos);
                eliminar_contexto(contexto);

                // buscar_proceso_por_pid también toma su propio mutex
                t_proceso* proceso = buscar_proceso_por_pid(pid);
                pthread_mutex_lock(&mutexListaPathsXPID);
                list_remove_element(listaPathsXPID, proceso);
                pthread_mutex_unlock(&mutexListaPathsXPID);
                destruir_proceso(proceso);

                list_destroy_and_destroy_elements(campos, free);

                int op_notificar = OP_PROCESO_LIBERADO;
                send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
                break;
            }
            case OP_SUSPENDER_PROCESO: {
                t_list* campos = recibir_paquete(sock);
                int pid = *(int*) list_get(campos, 0);
                loggear_info(logger, &mutex_logger, "PID: %d - Suspender Proceso", pid);

                suspender_proceso(pid, socket_swap);
                loggear_info(logger, &mutex_logger, "14");
                
                list_destroy_and_destroy_elements(campos, free);

                int op_notificar = OP_PROCESO_LIBERADO;
                send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);
                break;
            }
            case OP_SOLICITAR_DESUSPENSION: {
                t_list* campos = recibir_paquete(sock);
                int pid = *(int*) list_get(campos, 0);
                loggear_info(logger, &mutex_logger, "PID: %d - Solicitar Desuspensión", pid);

                desuspender_proceso(pid, socket_swap);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_MEM_ALLOC: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                uint32_t id_segmento = *(uint32_t*) list_get(campos, 1);
                uint32_t tamanio = *(uint32_t*) list_get(campos, 2);

                //actualizar_contexto_por_pid(pid, campos, sock, 3); //index_contexto=3 porque el contexto empieza en el índice 3 del paquete

                if(tamanio > tamanio_memoria) { //el tamaño del segmento no puede ser mayor que el total
                    loggear_warning(logger, &mutex_logger, "PID: %d - No hay suficiente memoria para asignar segmento %d de tamaño %d bytes", pid, id_segmento, tamanio);
                    t_paquete* resp = crear_paquete();
                    resp->codigo_operacion = OP_MEM_ALLOC_FAIL;
                    agregar_a_paquete(resp, &pid, sizeof(uint32_t));
                    enviar_paquete(resp, socket_scheduler_avisos);
                    eliminar_paquete(resp);

                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                t_contexto_ejecucion *unContexto = buscar_contexto_por_pid(pid);
                if(buscar_segmento_por_id(unContexto->tabla_segmentos, id_segmento)) { //no se pueden crear dos segmentos con el mismo id para un mismo proceso
                    loggear_warning(logger, &mutex_logger, "PID: %d - Ya existe segmento con ID %d", pid, id_segmento);
                    t_paquete* resp = crear_paquete();
                    resp->codigo_operacion = OP_MEM_ALLOC_FAIL;
                    agregar_a_paquete(resp, &pid, sizeof(uint32_t));
                    enviar_paquete(resp, socket_scheduler_avisos);
                    eliminar_paquete(resp);

                    list_destroy_and_destroy_elements(campos, free); //no lo agrego en mem_alloc por esto, para no pasar campos
                    break;
                }
                
                // IMPORTANTE: mem_alloc() puede necesitar compactar (compactar_memoria()),
                // lo que manda OP_HAY_COMPACTACION al Scheduler y hace sem_wait esperando
                // su confirmación (OP_CPU_DESALOJADAS). Esa confirmación llega por ESTE MISMO
                // socket de peticiones, que lee este mismo hilo en su while(1) principal.
                // Si llamáramos a mem_alloc() acá directamente, este hilo quedaría trabado
                // en el sem_wait sin poder volver a leer el socket, y jamás recibiría el
                // OP_CPU_DESALOJADAS que lo tiene que desbloquear: auto-deadlock. Por eso
                // se delega a un hilo aparte, dejando este hilo libre para seguir atendiendo
                // el socket de peticiones mientras dura la compactación.
                t_mem_alloc_pendiente_args* args_alloc = malloc(sizeof(t_mem_alloc_pendiente_args));
                args_alloc->contexto     = unContexto;
                args_alloc->id_segmento  = id_segmento;
                args_alloc->tamanio      = tamanio;
                args_alloc->pid          = pid;

                pthread_t hilo_mem_alloc;
                pthread_create(&hilo_mem_alloc, NULL, hilo_mem_alloc_con_compactacion, args_alloc);
                pthread_detach(hilo_mem_alloc);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_MEM_FREE: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                uint32_t id_segmento = *(uint32_t*) list_get(campos, 1);

                //actualizar_contexto_por_pid(pid, campos, sock, 2); //index_contexto=2 porque el contexto empieza en el índice 2 del paquete

                t_contexto_ejecucion* contexto = buscar_contexto_por_pid(pid);
                
                mem_free(contexto, id_segmento); //buscar_contexto_por_pid ya toma su propio mutex internamente

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_CPU_DESALOJADAS: {
                loggear_info(logger, &mutex_logger, "Kernel Scheduler notifica que todas las CPUs fueron desalojadas por compactación");
                sem_post(&sePuedeCompactar); //signal para que se prosiga con la compactación
                break;
            }
            case OP_FINALIZAR_TODOS_LOS_PROCESOS: {
                loggear_info(logger, &mutex_logger, "Kernel Scheduler notifica que ya finalizaron todos los procesos por manejo de BSOD");
                cerrar_servidor();
                break;
            }
            default:{
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock=%d", op, sock);
                //shutdown(sock, SHUT_RDWR);
                //close(sock);
                //return NULL;
            }
        }
    }

    return NULL;
}

// -----------------------------------------------------------------------
// Canal de AVISOS del Scheduler:
// Memory usa este socket para notificar al Scheduler.
// El Scheduler normalmente no envía nada por acá.
// -----------------------------------------------------------------------
void* atender_cliente_scheduler_avisos(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "Scheduler desconectado (avisos, sock=%d)", sock);
            pthread_mutex_lock(&mutex_sockets_scheduler);
            socket_scheduler_avisos = -1;
            pthread_mutex_unlock(&mutex_sockets_scheduler);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        // Este canal es unidireccional: Memory → Scheduler.
        // Si llega algo inesperado, solo se loguea.
        loggear_warning(logger, &mutex_logger, "Operación inesperada en canal de avisos (%d) sock=%d", op, sock);
    }

    return NULL;
}

void* atender_cliente_cpu(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "CPU desconectada (sock=%d)", sock);
            manejar_desconexion_cpu(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op)
        {
            case OP_PEDIR_CONTEXTO:
            {
                //recibe el PID ((pero también el path de un archivo de instrucciones? -->NO, scheduler lo manda!!))
                t_list* valores = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(valores, 0);
                list_destroy_and_destroy_elements(valores, free);

                loggear_info(logger, &mutex_logger, "DEBUG OP_PEDIR_CONTEXTO para PID=%u", pid);

                //busco el contexto de ejecución por PID, si no existe lo creo y lo agrego a la lista de contextos
                t_contexto_ejecucion* unContexto = buscar_contexto_por_pid(pid);
                if (!unContexto) {
                    unContexto = crear_contexto_inicializado(pid);
                }
                unContexto->tabla_sticks = listaSticks; //enviamos tabla de sticks actualizada, cpu no debería modificarla por lo que no hace falta que la devuelva 
                unContexto->tam_max_segmento = config_get_int_value(cfg, "SEGMENT_MAX_SIZE");
                //y envía el contexto de ejecución
                enviar_contexto(unContexto, sock);

                break;
            }
            case OP_FETCH:
            {
                //desempaquetar pid y pc
                t_list* valores = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(valores, 0);
                uint32_t pc  = *(uint32_t*) list_get(valores, 1);
                list_destroy_and_destroy_elements(valores, free);

                //buscar instrucción de acuerdo al pid y pc
                char* linea = buscar_instruccion_por_pid(pid, pc);
                if (!linea) {
                    loggear_error(logger, &mutex_logger, "No se encontró línea %u para PID %u", pc, pid);
                    break;
                }

                //y finalmente enviar instrucción a cpu :)
                t_paquete* p = crear_paquete();
                p->codigo_operacion = OP_ENVIAR_INSTRUCCION;
                agregar_a_paquete(p, linea, strlen(linea) + 1);
                usleep(delay_instruccion); //tranqui, no hace falta apurarse :p
                enviar_paquete(p, sock);
                eliminar_paquete(p);

                loggear_info(logger, &mutex_logger, "## PID: %u - Obtener instrucción: %u - Instrucción: %s", pid, pc, linea);
                
                break;
            }
            
            default:{
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock=%d", op, sock);
                //shutdown(sock, SHUT_RDWR);
                //close(sock);
                //return NULL;
            }
        }
    }

    return NULL;
}

void* atender_cliente_stick(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "Memory Stick desconectado (sock=%d)", sock);

            // Si había algún hilo esperando la respuesta a un pedido de
            // lectura/escritura sobre este stick, hay que despertarlo para
            // que no quede bloqueado para siempre (y con mutexListaSticks
            // tomado, lo que trabaría a TODOS los sticks).
            t_stick* stick = buscar_stick_por_socket(sock);
            if (stick) {
                pthread_mutex_lock(&stick->mutex_respuesta);
                stick->desconectado = true;
                pthread_mutex_unlock(&stick->mutex_respuesta);
                sem_post(&stick->sem_respuesta);
            }

            manejar_desconexion_stick(sock);
            if (!cerrando_por_bsod) {
                notificar_corrupcion();
            }

            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op) {
            case OP_LEIDO:
            case OP_ESCRITO: {
                // Estas son siempre respuestas a un OP_LEER_STICK/OP_ESCRIBIR_STICK
                // que disparó leer_memoria()/escribir_memoria(). Como este es el
                // único hilo que lee de 'sock', el paquete se guarda y se le avisa
                // por semáforo al hilo que quedó esperando, en vez de que ese hilo
                // intente hacer recv() por su cuenta (lo que causaba la carrera).
                t_list* paquete = recibir_paquete(sock);
                t_stick* stick = buscar_stick_por_socket(sock);
                if (!stick) {
                    loggear_warning(logger, &mutex_logger, "Respuesta de stick sin dueño (sock=%d)", sock);
                    if (paquete) list_destroy_and_destroy_elements(paquete, free);
                    break;
                }
                pthread_mutex_lock(&stick->mutex_respuesta);
                stick->op_respuesta = op;
                stick->datos_respuesta = paquete;
                pthread_mutex_unlock(&stick->mutex_respuesta);
                sem_post(&stick->sem_respuesta);
                break;
            }

            default:
                loggear_warning(logger, &mutex_logger, "Operación Stick desconocida (%d) en sock=%d", op, sock);
                break;
        }
    }

    return NULL;
}

void* atender_cliente_swap(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "Swap desconectada (sock=%d)", sock);
            socket_swap = -1;
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        // Agregar cases según protocolo con Swap
        switch (op){
            case OP_ESCRITO_SWAP:{
                loggear_info(logger,&mutex_logger,"Swap escribió en el bloque solicitado!");
                sem_post(&swapListo);
                break;
            }
            case OP_LEIDO_SWAP: {
                t_list* valores = recibir_paquete(sock);
                if(!valores || list_size(valores) < 1) {
                    loggear_error(logger, &mutex_logger, "Paquete OP_LEIDO_SWAP inválido");
                    if (valores) list_destroy_and_destroy_elements(valores, free);
                    break;
                }
                loggear_info(logger,&mutex_logger,"Swap leyó el bloque solicitado!");

                pthread_mutex_lock(&mutexRespuestaSwap);
                memcpy(respuesta_swap, list_get(valores, 0), size_block_swap);
                pthread_mutex_unlock(&mutexRespuestaSwap);

                list_destroy_and_destroy_elements(valores, free);
                sem_post(&swapListo);
                break;
            }
            case OP_LEIDO_SWAP_SIN_SEGMENTOS: {
                loggear_info(logger,&mutex_logger,"Swap leyó... pero bueno ese proceso no tenía segmentos");
                sem_post(&swapListo);
                break;
            }
            default:
                loggear_warning(logger, &mutex_logger, "Operación Swap desconocida (%d) en sock=%d", op, sock);
                break;
        }
    }

    return NULL;
}

void *atender_cliente(void *arg)
{
    int sock = (intptr_t) arg;

    int op = recibir_operacion(sock);
    if (op <= 0) {
        loggear_info(logger, &mutex_logger, "Cliente se desconecta antes (sock=%d)", sock);
        shutdown(sock, SHUT_RDWR);
        close(sock);
        pthread_mutex_lock(&mutex_hilos_activos);
        hilos_activos--;
        if (hilos_activos == 0) {
            pthread_cond_signal(&cond_hilos_activos);
        }
        pthread_mutex_unlock(&mutex_hilos_activos);
        return NULL;
    }

    // ------------- HANDSHAKE INICIAL -------------
    //identifica quien es el cliente y agrega a una lista (si pueden ser varios: cpus y sticks)
    switch (op) {

        case OP_HELLO_SCHEDULER_PETICIONES: {
            if (socket_scheduler_peticiones > 0) {
                loggear_error(logger, &mutex_logger, "ERR0R: Ya existe un socket de peticiones activo del KERNEL SCHEDULER (sock=%d, sock original=%d)", sock, socket_scheduler_peticiones);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                pthread_mutex_lock(&mutex_hilos_activos);
                hilos_activos--;
                if (hilos_activos == 0) {
                    pthread_cond_signal(&cond_hilos_activos);
                }
                pthread_mutex_unlock(&mutex_hilos_activos);
                return NULL;
            }

            pthread_mutex_lock(&mutex_sockets_scheduler);
            socket_scheduler_peticiones = sock;
            pthread_mutex_unlock(&mutex_sockets_scheduler);
            loggear_info(logger, &mutex_logger, "Kernel Scheduler - socket PETICIONES conectado (fd=%d)", sock);
            if(socket_scheduler_avisos > 0) loggear_info(logger, &mutex_logger, "## Kernel Scheduler Conectado - FD del socket: %d", socket_scheduler_peticiones);

            // El hilo se queda atendiendo las peticiones del Scheduler
            atender_cliente_scheduler_peticiones((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_SCHEDULER_AVISOS: {
            if (socket_scheduler_avisos > 0) {
                loggear_error(logger, &mutex_logger, "ERR0R: Ya existe un socket de avisos activo del KERNEL SCHEDULER (sock=%d, sock original=%d)", sock, socket_scheduler_avisos);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                pthread_mutex_lock(&mutex_hilos_activos);
                hilos_activos--;
                if (hilos_activos == 0) {
                    pthread_cond_signal(&cond_hilos_activos);
                }
                pthread_mutex_unlock(&mutex_hilos_activos);
                return NULL;
            }

            pthread_mutex_lock(&mutex_sockets_scheduler);
            socket_scheduler_avisos = sock;
            pthread_mutex_unlock(&mutex_sockets_scheduler);
            loggear_info(logger, &mutex_logger, "Kernel Scheduler - socket AVISOS conectado (fd=%d)", sock);
            pthread_mutex_lock(&mutex_sockets_scheduler);
            int fd_peticiones = socket_scheduler_peticiones;
            pthread_mutex_unlock(&mutex_sockets_scheduler);
            if(socket_scheduler_peticiones > 0) loggear_info(logger, &mutex_logger, "## Kernel Scheduler Conectado - FD del socket: %d", socket_scheduler_peticiones);

            // El hilo se queda atendiendo el canal de avisos
            atender_cliente_scheduler_avisos((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_CPU:{

            t_list* valores = recibir_paquete(sock);
            uint32_t id_cpu = *(uint32_t*) list_get(valores, 0);
            list_destroy_and_destroy_elements(valores, free);

            t_cpu *cpu = malloc(sizeof(t_cpu));
            cpu->socket = sock;
            cpu->id = id_cpu;
            cpu->estaOcupada = false;

            pthread_mutex_lock(&mutexCPUsConectados);
            list_add(listaCPUsConectados, cpu);
            pthread_mutex_unlock(&mutexCPUsConectados);
            //agregar? hay problemas si dos cpus se conectan "al mismo tiempo"?

            loggear_info(logger, &mutex_logger,"## CPU %d Conectada", id_cpu);

            // Aviso que hay un cpu disponible
            //sem_post(&semCPUsDisponibles);

            // El hilo se queda atendiendo esta CPU
            atender_cliente_cpu((void*)(intptr_t) sock);
            break;
        }
        
        case OP_HELLO_STICK:{
                
            t_list* valores = recibir_paquete(sock);
            uint32_t size_stick = *(uint32_t*) list_get(valores, 0);
            char* ip_stick    = (char*)      list_get(valores, 1);
            char* puerto_stick  = (char*)      list_get(valores, 2);

            t_stick *stick = malloc(sizeof(t_stick));
            stick->socket = sock;
            stick->ip = strdup(ip_stick);
            stick->puerto = strdup(puerto_stick);
            stick->size   = size_stick;

            // Sincronización pedido/respuesta: atender_cliente_stick es el
            // único que va a leer de este socket; quien pida leer/escribir
            // memoria espera acá en vez de competir por el recv().
            sem_init(&stick->sem_respuesta, 0, 0);
            pthread_mutex_init(&stick->mutex_respuesta, NULL);
            stick->op_respuesta = 0;
            stick->datos_respuesta = NULL;
            stick->desconectado = false;

            pthread_mutex_lock(&mutexListaSticks);
            list_add(listaSticks, stick);
            pthread_mutex_unlock(&mutexListaSticks);

            list_destroy_and_destroy_elements(valores, free);

            loggear_info(logger, &mutex_logger,"## Memory Stick de %d bytes Conectada", size_stick);
            loggear_info(logger, &mutex_logger, "Puerto del Memory Stick: %s", stick->puerto);
            
            t_hueco* ultimoHueco=NULL;
            pthread_mutex_lock(&mutexTablaHuecosLibres);
            if(!list_is_empty(tablaHuecosLibres)){
                ultimoHueco = list_get(tablaHuecosLibres, list_size(tablaHuecosLibres) - 1);
            }//la primera vez que se agrega un stick, el tamaño de la tabla es 0, 
            //entonces quedaría, en la posición de list_get, 0-1 y no se puede acceder al valor -1 de una lista
            pthread_mutex_unlock(&mutexTablaHuecosLibres);
            if(ultimoHueco && ultimoHueco->base + ultimoHueco->limite == tamanio_memoria) {
                //si el último hueco libre está al final de la memoria, lo extendemos
                pthread_mutex_lock(&mutexTablaHuecosLibres);
                list_remove(tablaHuecosLibres, list_size(tablaHuecosLibres) - 1);
                t_hueco* nuevoHueco = malloc(sizeof(t_hueco));
                nuevoHueco->base = ultimoHueco->base;
                nuevoHueco->limite = ultimoHueco->limite + size_stick;
                list_add(tablaHuecosLibres, nuevoHueco);
                pthread_mutex_unlock(&mutexTablaHuecosLibres);
                free(ultimoHueco);
            }
            else{ 
            //si no hay huecos libres o el último hueco libre no está al final de la memoria,
            //agregamos un nuevo hueco al final de la memoria
                t_hueco* nuevoHueco = malloc(sizeof(t_hueco));
                nuevoHueco->base = tamanio_memoria;
                nuevoHueco->limite = size_stick;
                pthread_mutex_lock(&mutexTablaHuecosLibres);
                list_add(tablaHuecosLibres, nuevoHueco);
                pthread_mutex_unlock(&mutexTablaHuecosLibres);
            }
            pthread_mutex_lock(&mutexTamanioTotalLibre);
            tamanio_total_libre += size_stick;
            pthread_mutex_unlock(&mutexTamanioTotalLibre);

            //aumentar tamaño máximo de la memoria total y notificar al Scheduler
            tamanio_memoria += size_stick;
            int op_notificar = OP_TAMANIO_MEMORIA_ACTUALIZADO;
            send(socket_scheduler_avisos, &op_notificar, sizeof(op_notificar), 0);//(?)ks se conecta siempre antes que stick
            loggear_info(logger, &mutex_logger, "Tamaño de la memoria actualizado de %d a %d bytes", tamanio_memoria - size_stick, tamanio_memoria);

            // El hilo se queda atendiendo este Stick
            atender_cliente_stick((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_SWAP:{

            if (socket_swap > 0) {
                loggear_error(logger, &mutex_logger, "ERR0R: Ya existe una instancia activa de SWAP (sock=%d, sock original=%d)", sock, socket_swap);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                pthread_mutex_lock(&mutex_hilos_activos);
                hilos_activos--;
                if (hilos_activos == 0) {
                    pthread_cond_signal(&cond_hilos_activos);
                }
                pthread_mutex_unlock(&mutex_hilos_activos);
                return NULL;
            }

            t_list* valores  = recibir_paquete(sock);
            size_block_swap  = *(uint32_t*) list_get(valores, 0);
            size_swap        = *(uint32_t*) list_get(valores, 1);

            tablaProcesosSwap = list_create();
            binarioSwap = list_create();
            pthread_mutex_lock(&mutexBinarioSwap);
            for (int i = 0; i < size_swap/size_block_swap; i++) list_add(binarioSwap, false);
            pthread_mutex_unlock(&mutexBinarioSwap);

            list_destroy_and_destroy_elements(valores, free);

            socket_swap = sock;
            loggear_info(logger, &mutex_logger,"Swap Conectada - Tamaño total: %d, Tamaño de bloque: %d", size_swap, size_block_swap);
            //if(respuesta_swap) free(respuesta_swap);
            respuesta_swap = malloc(size_block_swap);
            // El hilo se queda atendiendo Swap
            atender_cliente_swap((void*)(intptr_t) sock);
            break;
        }

        default:
        {
            loggear_warning(logger, &mutex_logger, "Operación HELLO desconocida (%d) en sock=%d", op, sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            pthread_mutex_lock(&mutex_hilos_activos);
            hilos_activos--;
            if (hilos_activos == 0) {
                pthread_cond_signal(&cond_hilos_activos);
            }
            pthread_mutex_unlock(&mutex_hilos_activos);
            return NULL;
        }
    }

    pthread_mutex_lock(&mutex_hilos_activos);
    hilos_activos--;
    if (hilos_activos == 0) {
        pthread_cond_signal(&cond_hilos_activos);
    }
    pthread_mutex_unlock(&mutex_hilos_activos);

    // El socket se cierra dentro de cada función de atención al desconectarse
    return NULL;
}

int main(int argc, char* argv[]) {
    if(argc < 2){ uso(argv[0]); return EXIT_FAILURE; }

    // argv[0] = ./bin/kernel_memory
    const char* ruta_cfg = argv[1]; // archivo de configuración

    //creamos el config
    cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    logger = log_create("kernel_memory.log", "MEMORY", true, LOG_LEVEL_INFO);

    listaCPUsConectados = list_create();
    listaSticks         = list_create();
    listaContextos      = list_create();
    listaPathsXPID      = list_create();
    tablaGeneralSegmentos = list_create();
    tablaHuecosLibres = list_create();
    
    //creamos servidor (clientes: scheduler, cpus, memory sticks y swap)
    loggear_info(logger, &mutex_logger, "Iniciando servidor KERNEL MEMORY...");
    char* puerto = config_get_string_value(cfg, "PUERTO_ESCUCHA");
    fd_servidor = iniciar_servidor(puerto, logger, &mutex_logger);
    if (fd_servidor < 0) {
        loggear_error(logger, &mutex_logger, "Error al crear servidor");
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }

    loggear_info(logger, &mutex_logger, "Servidor escuchando en puerto %s", puerto);
    signal(SIGINT, sigint);

    scripts_basepath = strdup(config_get_string_value(cfg, "SCRIPTS_BASEPATH"));
    delay_instruccion = config_get_int_value(cfg, "INSTRUCTION_DELAY")*1000;

    while (seguir_corriendo()) {
        int socket_cliente = esperar_cliente(fd_servidor, logger, &mutex_logger);
        if (socket_cliente < 0) {
            if (!seguir_corriendo()) {
                break;
            }
            continue;
        }

        pthread_mutex_lock(&mutex_hilos_activos);
        hilos_activos++;
        pthread_mutex_unlock(&mutex_hilos_activos);

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t)socket_cliente);
        pthread_detach(hilo);
    }

    //cerramos servidor y liberamos memoria
    cerrar_servidor();
    return EXIT_SUCCESS;
}