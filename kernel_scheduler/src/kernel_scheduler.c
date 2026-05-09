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

t_config *cfg = NULL;

int fd_servidor;
int socket_memory = 0;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <kernel_scheduler.config> <path_proceso_inicial>\n", prog);
}

static int correr = 1;
static pthread_mutex_t mutex_cerrar = PTHREAD_MUTEX_INITIALIZER;
static int ya_cerrado = 0;

void cerrar_servidor()
{
    pthread_mutex_lock(&mutex_cerrar);
    if (ya_cerrado) {
        pthread_mutex_unlock(&mutex_cerrar);
        return;
    }
    ya_cerrado = 1;
    pthread_mutex_unlock(&mutex_cerrar);

    correr = 0; 
    
    if (fd_servidor > 0) {
        shutdown(fd_servidor, SHUT_RDWR);
        close(fd_servidor);
        fd_servidor = -1;
    }

    if (socket_memory > 0) {
        shutdown(socket_memory, SHUT_RDWR);
        close(socket_memory);
        socket_memory = -1;
    }

    if (listaCPUsConectados) {
        list_destroy_and_destroy_elements(listaCPUsConectados, destruir_cpu);
        listaCPUsConectados = NULL;
    }

    if (listaIOs) {
        list_destroy_and_destroy_elements(listaIOs, destruir_io);
        listaIOs = NULL;
    }

    if (cfg) {
        config_destroy(cfg);
        cfg = NULL;
    }

    liberar_colas();

    if (logger) {
        log_info(logger, "KERNEL SCHEDULER cerrado correctamente.");
        log_destroy(logger);
        logger = NULL;
    }
}

void sigint(int signum) {
    log_info(logger, "Cerrando KERNEL SCHEDULER por SIGINT...");
    correr = 0;
    cerrar_servidor();
    exit(EXIT_SUCCESS);
}

void *atender_servidor(void *arg){
    int sock = (intptr_t) arg;
    while(1) {
        log_info(logger, "DEBUG atender_servidor: esperando operacion...");  // ← agregá esto
        int op = recibir_operacion(sock);
        log_info(logger, "DEBUG atender_servidor: recibi op=%d", op);       // ← y esto
        if(op <= 0) {
            if(correr) {
                log_error(logger, "Conexión cerrada por el Kernel Memory");
                cerrar_servidor();
                exit(EXIT_FAILURE);
            }
            break;
        }

        switch(op) {
            case OP_MENSAJE: {
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    log_error(logger, "OP_MENSAJE mal formado desde Kernel Memory");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                char* mensaje = list_get(campos, 0);
                log_info(logger, "## Lectura realizada: %s", mensaje);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_ATENDER_CORRUPCION: {
                manejar_bsod(sock);
                cerrar_servidor();
                break;
            }
            case OP_CONTEXTO_ACTUALIZADO: {
                /*t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    log_error(logger, "OP_CONTEXTO_ACTUALIZADO sin payload");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                uint32_t pid_actualizado = *(uint32_t*) list_get(campos, 0);
                list_destroy_and_destroy_elements(campos, free);*/
                break;
            }
            case OP_CONTEXTO_CREADO: {
                // Memory terminó de cargar un proceso nuevo — recibimos el PID y lo
                // movemos de pendientes a cola_new para que el planificador lo tome
                log_info(logger, "DEBUG: recibí OP_CONTEXTO_CREADO");
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    log_error(logger, "OP_CONTEXTO_CREADO sin payload");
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
                // Memory te devuelve tamaño y contenido
                int tamanio_respuesta = *(int*)  list_get(campos_respuesta, 0);
                char* contenido       = (char*) list_get(campos_respuesta, 1);

                // Necesitás saber a qué PID y a qué IO mandarle esto
                // → guardá el pid pendiente cuando mandás el pedido
                pthread_mutex_lock(&mutex_stdout_pendiente);
                uint32_t pid = pid_stdout_pendiente;
                pthread_mutex_unlock(&mutex_stdout_pendiente);

                t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT);
                if (io) {
                    t_paquete* p = crear_paquete();
                    p->codigo_operacion = OP_TIPO_STDOUT;
                    agregar_a_paquete(p, &pid, sizeof(uint32_t));
                    agregar_a_paquete(p, contenido, tamanio_respuesta);
                    enviar_paquete(p, io->socket);
                    eliminar_paquete(p);
                }

                list_destroy_and_destroy_elements(campos_respuesta, free);
                break;
            }
            default:
                log_warning(logger, "Operación desconocida (%d) en sock=%d", op, sock);
                break;
        }
    }

    liberar_conexion(sock);
    return EXIT_SUCCESS;
}

void *atender_cliente(void *arg)
{
    int sock = (intptr_t) arg;
    bool esIO = false;
    bool esCPU = false;

    int op = recibir_operacion(sock);
    if (op <= 0) {
        log_info(logger, "Cliente se desconecta antes (sock=%d)", sock);
        shutdown(sock, SHUT_RDWR);
        close(sock);
        return NULL;
    }

    // ------------- HANDSHAKE INICIAL -------------
    switch (op) {
        case OP_HELLO_IO: {
            esIO = true;

            int op2 = recibir_operacion(sock);
            if (op2 != OP_ID_IO) { 
                log_error(logger, "ERR0R: IO no envió su tipo e ID (sock=%d)", sock);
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
                    log_info(logger, "Me llego un IO de tipo SLEEP (id=%u)", id_io);
                    break;
                case OP_TIPO_STDIN:
                    log_info(logger, "Me llego un IO de tipo STDIN (id=%u)", id_io);
                    break;
                case OP_TIPO_STDOUT:
                    log_info(logger, "Me llego un IO de tipo STDOUT (id=%u)", id_io);
                    break;
                default:
                    log_error(logger, "Error: tipo de IO inválido (sock=%d)", sock);
                    shutdown(sock, SHUT_RDWR);
                    close(sock);
                    return NULL;
            }

            t_io *io = malloc(sizeof(t_io));
            io->socket = sock;
            io->tipo = op_tipo;
            io->id = id_io;
            
            pthread_mutex_lock(&mutexListaIOs);
            list_add(listaIOs, io);
            pthread_mutex_unlock(&mutexListaIOs);
            break;
        }

        case OP_HELLO_CPU: {
            esCPU = true;

            uint32_t op2 = recibir_operacion(sock);
            if (op2 != OP_CPU_ID) {
                log_error(logger, "Error: CPU no envió OP_CPU_ID (sock=%d)", sock);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                return NULL;
            }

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

            push_cola_mutex(cola_cpus_libres, cpu);
            sem_post(&sem_cpusDisponibles);

            //si hay procesos esperando, despertar al planificador de corto plazo
            if (queue_size(cola_ready->cola) > 0) {
                sem_post(&sem_hayReady);
            }

            log_info(logger, "## CPU %d Conectada", id_cpu);
            break;
        }

        default:
            log_warning(logger, "Operación HELLO desconocida (%d) en sock=%d", op, sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            return NULL;
    }

    // ------------- LOOP PRINCIPAL -------------
    while (1) {
        op = recibir_operacion(sock);

        if (op <= 0) {
            log_info(logger, "Cliente desconectado (sock=%d)", sock);
            if (esIO) {
                manejar_desconexion_io(sock);
            } else if (esCPU) {
                manejar_desconexion_cpu(sock);
            }
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        if (esCPU) {
            switch(op) {
                case OP_DEVOLVER_CONTEXTO: {
                    t_list* campos = recibir_paquete(sock);
                    uint32_t pid = *(uint32_t*) list_get(campos, 0);

                    if (bsod_activo) {
                        sem_post(&sem_cpus_terminadas);
                    } else {
                        t_cpu* cpu_liberada = buscar_cpu_por_socket(sock);
                        if (cpu_liberada) {
                            cpu_liberada->estaOcupada = false;
                            push_cola_mutex(cola_cpus_libres, cpu_liberada);
                            sem_post(&sem_cpusDisponibles);
                            if (queue_size(cola_ready->cola) > 0) {
                                sem_post(&sem_hayReady);
                            }
                        }

                        // Solo replanificar si el proceso no terminó
                        t_pcb* pcb = buscar_pcb_por_pid(pid);
                        if (pcb && pcb->estadoActual != ESTADO_EXIT) {
                            replanificar(pid);
                        }
                    }

                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }

                case OP_SYSCALL_CPU: {
                    t_list* campos = recibir_paquete(sock);
                    uint32_t pid = *(uint32_t*) list_get(campos, 0);
                    tipo_instruccion tipo_syscall = *(tipo_instruccion*) list_get(campos, 1);

                    log_info(logger, "## (%u) - Solicitó syscall: %d", pid, tipo_syscall);

                    int cod_op_contexto = recibir_operacion(sock);
                    if (cod_op_contexto != OP_DEVOLVER_CONTEXTO) {
                        log_error(logger, "Error: se esperaba OP_DEVOLVER_CONTEXTO después de OP_SYSCALL_CPU, pero se recibió %d", cod_op_contexto);
                        list_destroy_and_destroy_elements(campos, free);
                        break;
                    }
                    t_list* campos_contexto = recibir_paquete(sock);

                    enviar_contexto_a_memory(campos_contexto, socket_memory);

                    t_pcb* pcb = buscar_pcb_por_pid(pid);

                    // La CPU ya devolvió el contexto: queda libre para recibir otro proceso
                    t_cpu* cpu_liberada = buscar_cpu_por_socket(sock);
                    if (cpu_liberada) {
                        cpu_liberada->estaOcupada = false;
                        push_cola_mutex(cola_cpus_libres, cpu_liberada);
                        sem_post(&sem_cpusDisponibles);
                    }

                    switch (tipo_syscall) {
                        case INSTR_INIT_PROC: {
                            if (list_size(campos) < 4) break;
                            char* path = (char*) list_get(campos, 2);
                            uint32_t prioridad = (uint32_t) atoi((char*) list_get(campos, 3));
                            crear_proceso(path, prioridad, socket_memory);
                            if (pcb) {
                                cambiar_estado(pcb, cola_ready);
                                sem_post(&sem_hayReady);
                            }
                            break;
                        }
                        case INSTR_STDIN: {
                            manejar_IO_STDIN(campos, pid);
                            // el proceso ya fue movido a BLOCK dentro de manejar_IO_STDIN
                            break;
                        }
                        case INSTR_STDOUT: {
                            manejar_IO_STDOUT(campos, pid);
                            // el proceso ya fue movido a BLOCK dentro de manejar_IO_STDOUT
                            break;
                        }
                        case INSTR_SLEEP: {
                            if (list_size(campos) < 3) break;
                            manejar_IO_SLEEP(campos, pid);
                            // el proceso ya fue movido a BLOCK dentro de manejar_IO_SLEEP
                            break;
                        }
                        case INSTR_EXIT: {
                            finalizar_proceso_syscall(pid, socket_memory); 
                            break;
                        }
                        case INSTR_MUTEX_CREATE: {
                            if (list_size(campos) < 3) {
                                log_error(logger, "MUTEX_CREATE: faltan operandos (size=%d)", list_size(campos));
                                break;
                            }
                            char* nombre_mutex = (char*) list_get(campos, 2);
                            crear_mutex(nombre_mutex);
                            if (pcb) {
                                cambiar_estado(pcb, cola_ready);
                                sem_post(&sem_hayReady);
                            }
                            break;
                        }
                        case INSTR_MUTEX_LOCK: {
                            if (list_size(campos) < 3) {
                                log_error(logger, "MUTEX_LOCK: faltan operandos (size=%d)", list_size(campos));
                                break;
                            }
                            char* nombre_mutex = (char*) list_get(campos, 2); 
                            bool fue_bloqueado = bloquear_mutex(nombre_mutex, pid);
                            if (!fue_bloqueado) {
                                replanificar(pid);
                            }
                            // si fue_bloqueado == true, el proceso ya está en cola_block,
                            // no lo mandamos a ready
                            break;
                        }
                        case INSTR_MUTEX_UNLOCK: {
                            if (list_size(campos) < 3) {
                                log_error(logger, "MUTEX_UNLOCK: faltan operandos (size=%d)", list_size(campos));
                                break;
                            }
                            char* nombre_mutex = (char*) list_get(campos, 2);
                            desbloquear_mutex(nombre_mutex);
                            replanificar(pid);
                            break;
                        }
                        default: {
                            log_warning(logger, "Syscall desconocida (%d) en sock=%d", tipo_syscall, sock);
                            break;
                        }
                    }

                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                default: {
                    log_warning(logger, "Operación CPU desconocida (%d) en sock=%d", op, sock);
                    break;
                }
            } // fin switch(op)

        } else if (esIO) {
            switch(op) {
                case OP_BYE_IO: {
                    manejar_chau_io(sock);
                    break;
                }
                default: {
                    log_warning(logger, "Operación IO desconocida (%d) en sock=%d", op, sock);
                    break;
                }
            }
        }
    } // fin while(1)

    return NULL;
}

int main(int argc, char** argv){
    if(argc < 3){ uso(argv[0]); return EXIT_FAILURE; }

    const char* ruta_cfg      = argv[1];
    const char* path_proceso0 = argv[2];

    cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* ip_memory     = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");

    logger = log_create("kernel_scheduler.log", "SCHEDULER", true, LOG_LEVEL_DEBUG);

    socket_memory = crear_conexion(ip_memory, puerto_memory);
    if(socket_memory < 0){
        log_error(logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        log_destroy(logger);
        return EXIT_FAILURE;
    }
    log_info(logger, "## Conectado a Kernel Memory. IP: %s, Puerto: %s", ip_memory, puerto_memory);

    int op = OP_HELLO_SCHEDULER;
    send(socket_memory, &op, sizeof(op), 0);

    listaCPUsConectados = list_create();
    listaIOs = list_create();

    inicializar_syscalls();

    pthread_t hilo_cliente;
    pthread_create(&hilo_cliente, NULL, atender_servidor, (void*)(intptr_t)socket_memory);
    pthread_detach(hilo_cliente);

    log_info(logger, "Iniciando servidor Kernel Scheduler...");
    
    char* puerto = config_get_string_value(cfg, "PUERTO_ESCUCHA");
    fd_servidor = iniciar_servidor(puerto);
    if (fd_servidor < 0) {
        log_error(logger, "Error al crear servidor");
        log_destroy(logger);
        return EXIT_FAILURE;
    }

    log_info(logger, "Servidor escuchando en puerto %s", puerto);
    signal(SIGINT, sigint);

    planificar(ruta_cfg, path_proceso0, socket_memory);

    while (correr) {
        int socket_cliente = esperar_cliente(fd_servidor);
        if (socket_cliente < 0) {
            if (!correr) break;
            continue;
        }

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t)socket_cliente);
        pthread_detach(hilo);
    }

    cerrar_servidor();
    return EXIT_SUCCESS;
}