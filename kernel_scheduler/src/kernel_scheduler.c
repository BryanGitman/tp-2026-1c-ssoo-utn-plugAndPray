#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/hello.h>
#include <utils/protocolo.h>
#include <stdint.h>
#include <utils/estructuras.h>

#include <kernel_scheduler_desconexion.h>
#include <kernel_planificacion.h>
#include <kernel_syscalls.h>

t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

t_config *cfg = NULL;

int fd_servidor = -1;

int socket_memory_peticiones = 0;
int socket_memory_avisos     = 0;


static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <kernel_scheduler.config> <path_proceso_inicial>\n", prog);
}

static int correr = 1;
static pthread_mutex_t mutex_cerrar = PTHREAD_MUTEX_INITIALIZER;
static int ya_cerrado = 0;

pthread_mutex_t mutex_correr = PTHREAD_MUTEX_INITIALIZER;

static pthread_mutex_t mutex_fd_servidor = PTHREAD_MUTEX_INITIALIZER;


static int seguir_corriendo() {
    pthread_mutex_lock(&mutex_correr);
    int val = correr;
    pthread_mutex_unlock(&mutex_correr);
    return val;
}

void cerrar_servidor()
{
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

    pthread_mutex_lock(&mutex_fd_servidor);
    int fd = fd_servidor;
    fd_servidor = -1;
    pthread_mutex_unlock(&mutex_fd_servidor);

    if (fd > 0) {
        shutdown(fd, SHUT_RDWR);
        close(fd);
    }

    if (socket_memory_peticiones > 0) {
        shutdown(socket_memory_peticiones, SHUT_RDWR);
        close(socket_memory_peticiones);
        socket_memory_peticiones = -1;
    }

    if (socket_memory_avisos > 0) {
        shutdown(socket_memory_avisos, SHUT_RDWR);
        close(socket_memory_avisos);
        socket_memory_avisos = -1;
    }

    if (listaCPUsConectados) {
        pthread_mutex_lock(&mutexCPUsConectados);
        t_list* lista_local = listaCPUsConectados;
        listaCPUsConectados = NULL;
        pthread_mutex_unlock(&mutexCPUsConectados);

        if(lista_local) list_destroy_and_destroy_elements(lista_local, destruir_cpu);
    }

    if (listaIOs) {
        pthread_mutex_lock(&mutexListaIOs);
        t_list* lista_local = listaIOs;
        listaIOs = NULL;
        pthread_mutex_unlock(&mutexListaIOs); 

        if(lista_local) list_destroy_and_destroy_elements(lista_local, destruir_io);
    }

    if (cfg) {
        config_destroy(cfg);
        cfg = NULL;
    }

    liberar_colas();

    if (logger) {
        loggear_info(logger, &mutex_logger, "KERNEL SCHEDULER cerrado correctamente.");
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        logger = NULL;
    }
}

void sigint(int signum) {
    loggear_info(logger, &mutex_logger, "Cerrando KERNEL SCHEDULER por SIGINT...");
    pthread_mutex_lock(&mutex_correr);
    correr = 0;
    pthread_mutex_unlock(&mutex_correr);
    cerrar_servidor();
    exit(EXIT_SUCCESS);
}

void *atender_servidor_peticiones(void *arg) {
    int sock = (intptr_t) arg;

    while (1) {
        loggear_info(logger, &mutex_logger, "DEBUG atender_servidor_peticiones: esperando operacion...");
        int op = recibir_operacion(sock);
        loggear_info(logger, &mutex_logger, "DEBUG atender_servidor_peticiones: recibi op=%d", op);

        if (op <= 0) {
            if (seguir_corriendo()) {
                loggear_error(logger, &mutex_logger, "Conexión cerrada por el Kernel Memory (peticiones)");
                cerrar_servidor();
                pthread_exit(NULL);  
            }
            break;
        }

        switch (op) {
            case OP_CONTEXTO_ACTUALIZADO: {
                sem_post(&sem_contexto_actualizado);
                break;
            }
            case OP_CONTEXTO_CREADO: {
                loggear_info(logger, &mutex_logger, "DEBUG: recibí OP_CONTEXTO_CREADO");
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    loggear_error(logger, &mutex_logger, "OP_CONTEXTO_CREADO sin payload");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                uint32_t pid_creado = *(uint32_t*) list_get(campos, 0);
                list_destroy_and_destroy_elements(campos, free);
                confirmar_proceso_creado(pid_creado);
                break;
            }
            case OP_DATOS_STDOUT: {
                t_list* campos_respuesta = recibir_paquete(sock);
                int   tamanio_respuesta = *(int*)  list_get(campos_respuesta, 0);
                char* contenido         = (char*) list_get(campos_respuesta, 1);

                t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT);
                if (io) {
                    pthread_mutex_lock(&io->mutex_estado);
                    uint32_t pid = io->pid_en_curso;
                    pthread_mutex_unlock(&io->mutex_estado);

                    t_paquete* p = crear_paquete();
                    p->codigo_operacion = OP_TIPO_STDOUT;
                    agregar_a_paquete(p, &pid, sizeof(uint32_t));
                    agregar_a_paquete(p, contenido, tamanio_respuesta);

                    pthread_mutex_lock(&io->mutex_estado);
                    enviar_paquete(p, io->socket);
                    pthread_mutex_unlock(&io->mutex_estado);

                    eliminar_paquete(p);
                }

                list_destroy_and_destroy_elements(campos_respuesta, free);
                break;
            }
            case OP_RESPUESTA_ESPACIO_SUSPENDIDO: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid_resp     = *(uint32_t*) list_get(campos, 0);
                int      hay_espacio  = *(int*)      list_get(campos, 1);

                loggear_info(logger, &mutex_logger,
                    "## (%u) Kernel Memory respondió consulta de espacio: %s",
                    pid_resp, hay_espacio ? "HAY LUGAR" : "NO HAY LUGAR");

                procesar_respuesta_desuspension(pid_resp, hay_espacio);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_ESCRITURA_STDIN: {
                t_list* campos = recibir_paquete(sock);

                t_io* io = buscar_io_por_tipo(OP_TIPO_STDIN);
                uint32_t pid = io ? io->pid_en_curso : 0;

                loggear_info(logger, &mutex_logger, "(%u) STDIN escrito en Memory - pasa a READY", pid);
                replanificar(pid);

                // Recién acá termina de punta a punta el pedido de STDIN:
                // se libera el dispositivo y, si había alguien esperando, se despacha.
                if (io) {
                    liberar_io_y_despachar_siguiente(io, socket_memory_peticiones);
                }

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock peticiones=%d", op, sock);
                break;
        }
    }

    liberar_conexion(sock);
    return NULL;
}

void *atender_servidor_avisos(void *arg) {
    int sock = (intptr_t) arg;

    while (1) {
        loggear_info(logger, &mutex_logger, "DEBUG atender_servidor_avisos: esperando operacion...");
        int op = recibir_operacion(sock);
        loggear_info(logger, &mutex_logger, "DEBUG atender_servidor_avisos: recibi op=%d", op);

        if (op <= 0) {
            if (seguir_corriendo()) {
                loggear_error(logger, &mutex_logger, "Conexión cerrada por el Kernel Memory (avisos)");
                cerrar_servidor();
                pthread_exit(NULL); 
            }
            break;
        }

        switch (op) {
            case OP_ATENDER_CORRUPCION: {
                manejar_bsod(sock);
                cerrar_servidor();
                break;
            }
            case OP_HAY_COMPACTACION: {
                loggear_info(logger, &mutex_logger, "Kernel Memory notifica que es necesario compactar - desalojando CPUs ocupadas");
                manejar_compactacion(socket_memory_peticiones);
                break;
            }
            case OP_COMPACTACION_FINALIZADA: {
                loggear_info(logger, &mutex_logger, "## Fin de compactación");
                // La memoria se reordenó, puede haber nuevos huecos contiguos grandes
                revisar_y_des_suspender();
                break;
            }
            case OP_TAMANIO_MEMORIA_ACTUALIZADO: {
                loggear_info(logger, &mutex_logger, "Tamaño de memoria actualizado (Memory Stick conectado)");
                // Entró más espacio físico global, intentamos traer procesos de SWAP
                revisar_y_des_suspender();
                break;
            }
            case OP_PROCESO_LIBERADO: {
                loggear_info(logger, &mutex_logger, "Kernel Memory informa que un proceso liberó sus segmentos");
                // Espacio liberado por un EXIT, evaluamos mediano plazo
                revisar_y_des_suspender();
                break;
            }
            case OP_RESPUESTA_ESPACIO_SUSPENDIDO: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid_resp     = *(uint32_t*) list_get(campos, 0);
                int      hay_espacio  = *(int*)      list_get(campos, 1);

                loggear_info(logger, &mutex_logger,
                    "(%u) Kernel Memory respondió consulta de espacio: %s",
                    pid_resp, hay_espacio ? "HAY LUGAR" : "NO HAY LUGAR");

                procesar_respuesta_desuspension(pid_resp, hay_espacio);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_MEM_ALLOC_OK: {
                // IMPORTANTE: kernel_memory manda un paquete completo (op + tamaño + pid),
                // hay que consumirlo entero o se desincroniza el socket.
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = (campos && list_size(campos) >= 1)
                    ? *(uint32_t*) list_get(campos, 0)
                    : pid_mem_alloc_pendiente; // fallback por compatibilidad
                if (campos) list_destroy_and_destroy_elements(campos, free);

                loggear_info(logger, &mutex_logger, "(%u) Memoria asignada correctamente", pid);
                replanificar(pid);
                break;
            }
            case OP_MEM_ALLOC_FAIL: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = (campos && list_size(campos) >= 1)
                    ? *(uint32_t*) list_get(campos, 0)
                    : pid_mem_alloc_pendiente;
                if (campos) list_destroy_and_destroy_elements(campos, free);

                loggear_error(logger, &mutex_logger, "(%u) Fallo al asignar memoria - finalizando proceso", pid);
                finalizar_proceso_syscall(pid, socket_memory_peticiones);
                break;
            }
            case OP_MEM_FREE_OK: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = (campos && list_size(campos) >= 1)
                    ? *(uint32_t*) list_get(campos, 0)
                    : pid_mem_free_pendiente;
                if (campos) list_destroy_and_destroy_elements(campos, free);

                loggear_info(logger, &mutex_logger, "(%u) Memoria liberada correctamente", pid);
                replanificar(pid);
                break;
            }
            case OP_MEM_FREE_FAIL: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = (campos && list_size(campos) >= 1)
                    ? *(uint32_t*) list_get(campos, 0)
                    : pid_mem_free_pendiente;
                if (campos) list_destroy_and_destroy_elements(campos, free);

                loggear_error(logger, &mutex_logger, "(%u) Fallo al liberar memoria - finalizando proceso", pid);
                finalizar_proceso_syscall(pid, socket_memory_peticiones);
                break;
            }
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock avisos=%d", op, sock);
                break;
        }
    }

    return NULL;
}


void* atender_cliente_cpu_peticiones(void* arg) {
    int sock = (intptr_t) arg;
    loggear_info(logger, &mutex_logger, "[PETICIONES] hilo arrancado con sock=%d", sock);

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "CPU desconectada (sock=%d)", sock);
            manejar_desconexion_cpu(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op) {
            case OP_SYSCALL_MAS_CONTEXTO: {
                t_list* campos = recibir_paquete(sock);

                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                tipo_instruccion tipo_syscall = *(tipo_instruccion*) list_get(campos, 1);

                loggear_info(logger, &mutex_logger, "## (%u) - Solicitó syscall: %s", pid, syscall_a_string(tipo_syscall));

                t_pcb* pcb = buscar_pcb_por_pid(pid);
                if (pcb) {
                    sem_post(&pcb->sem_cancelado);
                }

                int indice_contexto;
                switch (tipo_syscall) {
                    case INSTR_EXIT:
                        indice_contexto = 2;
                        break;
                    case INSTR_MUTEX_CREATE:
                    case INSTR_MUTEX_LOCK:
                    case INSTR_MUTEX_UNLOCK:
                    case INSTR_MEM_FREE:
                    case INSTR_SLEEP:
                        indice_contexto = 3;
                        break;
                    case INSTR_STDIN:
                    case INSTR_STDOUT:
                    case INSTR_INIT_PROC:
                    case INSTR_MEM_ALLOC:
                        indice_contexto = 4;
                        break;
                    default:
                        indice_contexto = 2;
                        break;
                }

                uint32_t* pid_contexto_copia = malloc(sizeof(uint32_t));
                *pid_contexto_copia = *(uint32_t*) list_get(campos, indice_contexto);

                t_registros* registros_copia = malloc(sizeof(t_registros));
                memcpy(registros_copia, list_get(campos, indice_contexto + 1), sizeof(t_registros));

                int cantidad_segmentos = *(int*) list_get(campos, indice_contexto + 2);
                int* cantidad_segmentos_copia = malloc(sizeof(int));
                *cantidad_segmentos_copia = cantidad_segmentos;

                t_list* campos_contexto = list_create();
                list_add(campos_contexto, pid_contexto_copia);
                list_add(campos_contexto, registros_copia);
                list_add(campos_contexto, cantidad_segmentos_copia);
                for (int i = 0; i < cantidad_segmentos; i++) {
                    t_segmento* segmentos_copia = malloc(sizeof(t_segmento));
                    memcpy(segmentos_copia, list_get(campos, indice_contexto + 3 + i), sizeof(t_segmento));
                    list_add(campos_contexto, segmentos_copia);
                }

                enviar_contexto_a_memory(campos_contexto, socket_memory_peticiones);

                switch (tipo_syscall) {
                    case INSTR_STDIN:
                    case INSTR_STDOUT:
                    case INSTR_SLEEP: {
                        // Re-buscar pcb porque puede haber cambiado de estado
                        t_pcb* pcb_block = buscar_pcb_por_pid(pid);
                        if (pcb_block) cambiar_estado(pcb_block, cola_block);
                        break;
                    }
                    default:
                        break;
                }

                t_cpu_scheduler* cpu_liberada = buscar_cpu_por_socket_peticiones(sock);
                if (cpu_liberada) {
                    pthread_mutex_lock(&mutexCPUsConectados);  
                    cpu_liberada->estaOcupada = false;
                    cpu_liberada->pid_actual = 0;
                    pthread_mutex_unlock(&mutexCPUsConectados); 
                    push_cola_mutex(cola_cpus_libres, cpu_liberada);
                    sem_post(&sem_cpusDisponibles);
                }

                switch (tipo_syscall) {
                    case INSTR_INIT_PROC: {
                        char*    path      = (char*)    list_get(campos, 2);
                        uint32_t prioridad = (uint32_t) atoi((char*) list_get(campos, 3));
                        crear_proceso(path, prioridad, socket_memory_peticiones);
                        // Re-buscar pcb para no usar puntero potencialmente inválido
                        t_pcb* pcb_init = buscar_pcb_por_pid(pid);
                        if (pcb_init) {
                            mover_a_ready(pcb_init); // antes: cambiar_estado + sem_post
                        }
                        break;
                    }
                    case INSTR_STDIN:
                        manejar_IO_STDIN(campos, pid, socket_memory_peticiones);
                        break;
                    case INSTR_STDOUT:
                        manejar_IO_STDOUT(campos, pid, socket_memory_peticiones);
                        break;
                    case INSTR_SLEEP:
                        manejar_IO_SLEEP(campos, pid);
                        break;
                    case INSTR_EXIT:
                        finalizar_proceso_syscall(pid, socket_memory_peticiones);
                        break;
                    case INSTR_MUTEX_CREATE: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        crear_mutex(nombre_mutex);
                        t_pcb* pcb_mc = buscar_pcb_por_pid(pid);
                        if (pcb_mc) {
                            mover_a_ready(pcb_mc);
                        }
                        break;
                    }
                    case INSTR_MUTEX_LOCK: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        bool fue_bloqueado = bloquear_mutex(nombre_mutex, pid);
                        if (!fue_bloqueado) replanificar(pid);
                        break;
                    }
                    case INSTR_MUTEX_UNLOCK: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        desbloquear_mutex(nombre_mutex);
                        replanificar(pid);
                        break;
                    }
                    case INSTR_MEM_ALLOC: {
                        const char* str_id_segmento = (char*) list_get(campos, 2);
                        const char* str_tamanio = (char*) list_get(campos, 3);
                        uint32_t id_segmento = (uint32_t) atoi(str_id_segmento);
                        uint32_t tamanio     = (uint32_t) atoi(str_tamanio);

                        manejar_mem_alloc(pid, id_segmento, tamanio, socket_memory_peticiones);
                        break;
                    }
                    case INSTR_MEM_FREE: {
                        const char* str_id_segmento = (char*) list_get(campos, 2);
                        uint32_t id_segmento = (uint32_t) atoi(str_id_segmento);
                        manejar_mem_free(pid, id_segmento, socket_memory_peticiones);
                        break;
                    }
                    default:
                        loggear_warning(logger, &mutex_logger, "Syscall desconocida (%d)", tipo_syscall);
                        break;
                }
                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_INTERRUPCION_MAS_CONTEXTO: {
                t_list* campos = recibir_paquete(sock);
 
                uint32_t pid    = *(uint32_t*) list_get(campos, 0);
                uint32_t motivo = *(uint32_t*) list_get(campos, 1);
 
                t_pcb* pcb = buscar_pcb_por_pid(pid);
                if (pcb) sem_post(&pcb->sem_cancelado);

                if (pcb) {
                    loggear_info(logger, &mutex_logger, "[INTERRUPCION] PID=%u estado actual antes de cambiar: %s",
                             pid, estado_a_string(pcb->estadoActual));
                } else {
                    loggear_warning(logger, &mutex_logger, "[INTERRUPCION] PID=%u no encontrado (ya finalizó), ignorando", pid);
                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }
 
                t_registros* registros_copia = malloc(sizeof(t_registros));
                memcpy(registros_copia, list_get(campos, 2), sizeof(t_registros));
 
                int cantidad_segmentos = *(int*) list_get(campos, 3);
                int* cantidad_segmentos_copia = malloc(sizeof(int));
                *cantidad_segmentos_copia = cantidad_segmentos;
 
                uint32_t* pid_copia = malloc(sizeof(uint32_t));
                *pid_copia = pid;
 
                t_list* campos_contexto = list_create();
                list_add(campos_contexto, pid_copia);
                list_add(campos_contexto, registros_copia);
                list_add(campos_contexto, cantidad_segmentos_copia);
                for (int i = 0; i < cantidad_segmentos; i++) {
                    t_segmento* seg_copia = malloc(sizeof(t_segmento));
                    memcpy(seg_copia, list_get(campos, 4 + i), sizeof(t_segmento));
                    list_add(campos_contexto, seg_copia);
                }
 
                enviar_contexto_a_memory(campos_contexto, socket_memory_peticiones);
 
                t_pcb* pcb_actual = buscar_pcb_por_pid(pid);
                if (pcb_actual && pcb_actual->estadoActual == ESTADO_EXEC) {
                    loggear_info(logger, &mutex_logger, "[INTERRUPCION] PID=%u | estado=%s | pcb=%p",
                            pid, estado_a_string(pcb_actual->estadoActual), (void*) pcb_actual);
 
                    if (motivo == OP_INT_BSOD) {
                        sem_post(&sem_cpus_terminadas);
                    } else if (motivo == MOTIVO_SEG_FAULT) {
                        loggear_error(logger, &mutex_logger, "## (%u) - finalizo su ejecucion con motivo de segmentation fault", pid);
                        finalizar_proceso_syscall(pid, socket_memory_peticiones);
                    } else if (motivo == OP_INT_COMPACTACION) {
                        mover_a_ready_frente(pcb_actual);
                        sem_post(&sem_cpus_desalojadas_compactacion);
                    } else {
                        char* algoritmo = config_get_string_value(cfg, "PLANIFICATION_ALGORITHM");
                        if (strcmp(algoritmo, "CMN") == 0 && motivo == OP_INT_PREEMPTION) {
                            mover_a_ready_frente_cmn(pcb_actual);
                        } else {
                            mover_a_ready(pcb_actual);
                        }
                    }
                }
 
                t_cpu_scheduler* cpu_liberada = buscar_cpu_por_socket_peticiones(sock);
                if (cpu_liberada) {
                    cpu_liberada->estaOcupada = false;
                    if (motivo != OP_INT_BSOD) {
                        push_cola_mutex(cola_cpus_libres, cpu_liberada);
                        sem_post(&sem_cpusDisponibles);
                    }
                }
                loggear_info(logger, &mutex_logger, "(%u) - Desalojado por interrupcion (motivo=%u)", pid, motivo);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            default: {
                loggear_warning(logger, &mutex_logger, "Operación CPU desconocida (%d) en sock=%d", op, sock);
                break;
            }
        }
    }

    return NULL;
}

void* atender_cliente_cpu_interrupciones(void* arg) {
    int sock = (intptr_t) arg;
    loggear_info(logger, &mutex_logger, "[INTERRUPCIONES] hilo arrancado con sock=%d", sock);

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "CPU desconectada (sock=%d)", sock);
            manejar_desconexion_cpu(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op) {
            case OP_INTERRUPTION: {
                t_list* campos = recibir_paquete(sock);
                uint32_t motivo = *(uint32_t*) list_get(campos, 0);
                uint32_t pid    = *(uint32_t*) list_get(campos, 1);
                list_destroy_and_destroy_elements(campos, free);

                if (motivo == OP_INT_QUANTUM) {
                    loggear_info(logger, &mutex_logger, "(%u) - Quantum expirado, esperando contexto de vuelta", pid);
                } else if (motivo == OP_INT_BSOD) {
                    sem_post(&sem_cpus_terminadas);
                } else {
                    loggear_warning(logger, &mutex_logger, "Motivo de interrupcion desconocido: %u (PID=%u)", motivo, pid);
                }
                break;
            }
            default: {
                loggear_warning(logger, &mutex_logger, "Operación CPU desconocida (%d) en sock=%d", op, sock);
                break;
            }
        }
    }

    return NULL;
}

void* atender_cliente_io(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "IO desconectado (sock=%d)", sock);
            manejar_desconexion_io(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        if (op == OP_BYE_IO) {
            manejar_chau_io(sock, socket_memory_peticiones);
        } else {
            loggear_warning(logger, &mutex_logger, "Operación IO desconocida (%d) en sock=%d", op, sock);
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
        return NULL;
    }

    switch (op) {
        case OP_HELLO_IO: {
            int op2 = recibir_operacion(sock);
            if (op2 != OP_ID_IO) {
                loggear_error(logger, &mutex_logger, "ERROR: IO no envió su tipo e ID (sock=%d)", sock);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                return NULL;
            }

            t_list* valores = recibir_paquete(sock);
            int      op_tipo = *(int*)      list_get(valores, 0);
            uint32_t id_io   = *(uint32_t*) list_get(valores, 1);
            list_destroy_and_destroy_elements(valores, free);

            switch (op_tipo) {
                case OP_TIPO_SLEEP:
                    loggear_info(logger, &mutex_logger, "Me llegó un IO de tipo SLEEP (id=%u)", id_io);
                    break;
                case OP_TIPO_STDIN:
                    loggear_info(logger, &mutex_logger, "Me llegó un IO de tipo STDIN (id=%u)", id_io);
                    break;
                case OP_TIPO_STDOUT:
                    loggear_info(logger, &mutex_logger, "Me llegó un IO de tipo STDOUT (id=%u)", id_io);
                    break;
                default:
                    loggear_error(logger, &mutex_logger, "Error: tipo de IO inválido (sock=%d)", sock);
                    shutdown(sock, SHUT_RDWR);
                    close(sock);
                    return NULL;
            }

            t_io *io = malloc(sizeof(t_io));
            io->socket = sock;
            io->tipo   = op_tipo;
            io->id     = id_io;
            inicializar_estado_io(io); // ocupado=false, cola vacía, mutex propio

            pthread_mutex_lock(&mutexListaIOs);
            list_add(listaIOs, io);
            pthread_mutex_unlock(&mutexListaIOs);

            atender_cliente_io((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_CPU_PETICIONES: {
            t_list* valores = recibir_paquete(sock);
            uint32_t id_cpu = *(uint32_t*) list_get(valores, 0);
            list_destroy_and_destroy_elements(valores, free);

            t_cpu_scheduler *cpu = malloc(sizeof(t_cpu_scheduler));
            cpu->socket_peticiones     = sock;
            cpu->socket_interrupciones = -1;
            cpu->id                    = id_cpu;
            cpu->estaOcupada           = false;
            cpu->ambos_sockets_registrados = false;
            pthread_mutex_init(&cpu->mutex_registro, NULL);
            pthread_cond_init(&cpu->cond_registro, NULL);

            pthread_mutex_lock(&mutexCPUsConectados);
            list_add(listaCPUsConectados, cpu);
            pthread_mutex_unlock(&mutexCPUsConectados);

            loggear_info(logger, &mutex_logger, "## CPU %d Conectada", id_cpu);
            atender_cliente_cpu_peticiones((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_CPU_INTERRUPCIONES: {
            t_list* valores = recibir_paquete(sock);
            uint32_t id_cpu = *(uint32_t*) list_get(valores, 0);
            list_destroy_and_destroy_elements(valores, free);

            // Esperar hasta que PETICIONES haya registrado la CPU
            t_cpu_scheduler* cpu = NULL;
            while (cpu == NULL) {
                cpu = buscar_cpu_por_id(id_cpu);
                if (cpu == NULL) usleep(1000); // 1ms, espera activa corta
            }

            cpu->socket_interrupciones = sock;

            pthread_mutex_lock(&cpu->mutex_registro);
            cpu->ambos_sockets_registrados = true;
            pthread_cond_signal(&cpu->cond_registro);
            pthread_mutex_unlock(&cpu->mutex_registro);

            push_cola_mutex(cola_cpus_libres, cpu);
            sem_post(&sem_cpusDisponibles);
            loggear_info(logger, &mutex_logger, "CPU %d lista (ambos sockets)", id_cpu);

            atender_cliente_cpu_interrupciones((void*)(intptr_t) sock);
            break;
        }

        default:
            loggear_warning(logger, &mutex_logger, "Operación HELLO desconocida (%d) en sock=%d", op, sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            return NULL;
    }

    return NULL;
}

const char* syscall_a_string(tipo_instruccion tipo) {
    switch (tipo) {
        case INSTR_EXIT:         return "EXIT";
        case INSTR_MUTEX_CREATE: return "MUTEX_CREATE";
        case INSTR_MUTEX_LOCK:   return "MUTEX_LOCK";
        case INSTR_MUTEX_UNLOCK: return "MUTEX_UNLOCK";
        case INSTR_MEM_FREE:     return "MEM_FREE";
        case INSTR_SLEEP:        return "SLEEP";
        case INSTR_STDIN:        return "STDIN";
        case INSTR_STDOUT:       return "STDOUT";
        case INSTR_INIT_PROC:    return "INIT_PROC";
        case INSTR_MEM_ALLOC:    return "MEM_ALLOC";
        default:                 return "DESCONOCIDA";
    }
}

int main(int argc, char** argv){
    if (argc < 3) { uso(argv[0]); return EXIT_FAILURE; }

    const char* ruta_cfg      = argv[1];
    const char* path_proceso0 = argv[2];

    cfg = config_create((char*) ruta_cfg);
    if (!cfg) { fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* ip_memory     = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");

    logger = log_create("kernel_scheduler.log", "SCHEDULER", true, LOG_LEVEL_INFO);

    socket_memory_peticiones = crear_conexion(ip_memory, puerto_memory);
    socket_memory_avisos     = crear_conexion(ip_memory, puerto_memory);

    if (socket_memory_peticiones < 0 || socket_memory_avisos < 0) {
        loggear_error(logger, &mutex_logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }

    loggear_info(logger, &mutex_logger, "## Conectado a Kernel Memory.");

    int op_avisos = OP_HELLO_SCHEDULER_AVISOS;
    send(socket_memory_avisos, &op_avisos, sizeof(op_avisos), 0);

    int op_peticiones = OP_HELLO_SCHEDULER_PETICIONES;
    send(socket_memory_peticiones, &op_peticiones, sizeof(op_peticiones), 0);

    listaCPUsConectados = list_create();
    listaIOs = list_create();

    inicializar_syscalls();

    pthread_t hilo_avisos;
    pthread_t hilo_peticiones;
    pthread_create(&hilo_avisos,     NULL, atender_servidor_avisos,     (void*)(intptr_t) socket_memory_avisos);
    pthread_create(&hilo_peticiones, NULL, atender_servidor_peticiones, (void*)(intptr_t) socket_memory_peticiones);
    pthread_detach(hilo_avisos);
    pthread_detach(hilo_peticiones);

    loggear_info(logger, &mutex_logger, "Iniciando servidor Kernel Scheduler...");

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

    planificar(ruta_cfg, path_proceso0, socket_memory_peticiones);

    while (seguir_corriendo()) {
        pthread_mutex_lock(&mutex_fd_servidor);
        int fd = fd_servidor;
        pthread_mutex_unlock(&mutex_fd_servidor);
        int socket_cliente = esperar_cliente(fd, logger, &mutex_logger);
        if (socket_cliente < 0) {
            if (!seguir_corriendo()) break;
            continue;
        }

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t) socket_cliente);
        pthread_detach(hilo);
    }

    cerrar_servidor();
    return EXIT_SUCCESS;
}