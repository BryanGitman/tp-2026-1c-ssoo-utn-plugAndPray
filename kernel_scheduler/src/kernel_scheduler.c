#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/hello.h>  // iniciar_servidor, esperar_cliente, recibir_mensaje, crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h>
#include <stdint.h>

#include <kernel_scheduler_desconexion.h>
#include <kernel_planificacion.h>

t_config *cfg = NULL;

int fd_servidor;
int socket_memory = 0;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <kernel_scheduler.config> <path_proceso_inicial>\n", prog);
}

static int correr = 1;
void cerrar_servidor()
{
    if (fd_servidor > 0) {
        shutdown(fd_servidor, SHUT_RDWR);
        close(fd_servidor);
        fd_servidor = -1;
    }

    if (listaCPUsConectados) {
        list_destroy_and_destroy_elements(listaCPUsConectados, destruir_cpu);
        listaCPUsConectados = NULL;
    }

    if (listaIOs) {
        list_destroy_and_destroy_elements(listaIOs, destruir_io);
        listaIOs = NULL;
    }

    log_info(logger, "KERNEL SCHEDULER cerrado correctamente.");

    // --- Destruir logs ---
    config_destroy(cfg);
    if (logger)
        log_destroy(logger);
}

void sigint(int signum) {
    log_info(logger, "Cerrando KERNEL SCHEDULER por SIGINT...");

    correr = 0;

    // --- Cerrar socket del servidor ---

    cerrar_servidor();

    exit(EXIT_SUCCESS);
}

void *atender_servidor(void *arg)
{
    int sock = (intptr_t) arg;
     // Esperar mensajes/respuestas del Memory
    while(1) {
        int op = recibir_operacion(sock); //bloquea hasta recibir el codigo de operacion
        if(op <= 0) {
            log_error(logger, "Conexión cerrada por el Kernel Memory");
            cerrar_servidor();
            exit(EXIT_FAILURE);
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

            case OP_ATENDER_CORRUPCION: {
                manejar_bsod(sock);
                cerrar_servidor();
                break;
            }
                char* mensaje = list_get(campos, 0);  // string que mandó el Memory

                log_info(logger, "## Lectura realizada: %s", mensaje);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            default:
                log_warning(logger, "Operación desconocida (%d) en sock=%d", op, sock);
                break;
        }
    }

    // Liberar recursos si salimos del loop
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
                log_error(logger, "ERR0R: IO no envió su tipo e ID  (sock=%d)", sock);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                return NULL;
            }

            t_list* valores = recibir_paquete(sock);
            int      op_tipo = *(int*)      list_get(valores, 0);
            uint32_t id_io   = *(uint32_t*) list_get(valores, 1);

            list_destroy_and_destroy_elements(valores, free);

            switch (op_tipo) {
                case OP_TIPO_SLEEP: {
                    log_info(logger, "Me llego un IO de tipo SLEEP (id=%u)", id_io);
                    break;
                }

                case OP_TIPO_STDIN: {
                    log_info(logger, "Me llego un IO de tipo STDIN (id=%u)", id_io);
                    break;
                }

                case OP_TIPO_STDOUT: {
                    log_info(logger, "Me llego un IO de tipo STDOUT (id=%u)", id_io);
                    break;
                }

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

            uint32_t id_cpu;
            recv(sock, &id_cpu, sizeof(id_cpu), MSG_WAITALL);

            t_cpu *cpu = malloc(sizeof(t_cpu));
            cpu->socket = sock;
            cpu->id = id_cpu;

            pthread_mutex_lock(&mutexCPUsConectados);
            list_add(listaCPUsConectados, cpu);
            pthread_mutex_unlock(&mutexCPUsConectados);

            push_cola_mutex(cola_cpus_libres, cpu);
            sem_post(&sem_cpusDisponibles);

            log_info(logger,"## CPU %d Conectada", id_cpu);

            // Aviso que hay un cpu disponible
            //sem_post(&semCPUsDisponibles);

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
                case OP_DEVOLVER_PCB: {
                    // recibo el pcb q se estaba ejecutanding
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                
                if (bsod_activo) {
                    sem_post(&sem_cpus_terminadas); // aviso q la cpu termino :D
                }
                list_destroy_and_destroy_elements(campos, free);
                break;
            }
                case OP_INIT_PROC: {
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 2) {
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }

                char* path = (char*) list_get(campos, 0); // ya es string, no desreferenciar
                uint32_t prioridad = *(uint32_t*)list_get(campos, 1);

                crear_proceso(path, prioridad, socket_memory); // el Scheduler arma el PCB

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            default: 
                log_warning(logger, "Operación desconocida (%d) en sock=%d", op, sock);
            }
        }
    }
    return NULL;
}

int main(int argc, char** argv){
    if(argc < 3){ uso(argv[0]); return EXIT_FAILURE; }


    // argv[0] = nombre del programa
    const char* ruta_cfg   = argv[1]; // archivo de configuración
    const char* path_proceso0 = argv[2]; // archivo de proceso inicial

    //creamos el config
    cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }


    char* ip_memory = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");


    logger = log_create("kernel_scheduler.log", "SCHEDULER", true, LOG_LEVEL_DEBUG);

    //conexion con Memory
    socket_memory = crear_conexion(ip_memory, puerto_memory);
    if(socket_memory < 0){
        log_error(logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        log_destroy(logger);
        return EXIT_FAILURE;
    }
    log_info(logger, "## Conectado a Kernel Memory. IP: %s, Puerto: %s", ip_memory, puerto_memory);

    // Handshake
    int op = OP_HELLO_SCHEDULER;
    send(socket_memory, &op, sizeof(op), 0);

    pthread_t hilo_cliente;
    pthread_create(&hilo_cliente, NULL, atender_servidor, (void*)(intptr_t)socket_memory);
    pthread_detach(hilo_cliente);

    listaCPUsConectados = list_create();
    listaIOs= list_create();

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

    planificar(ruta_cfg, path_proceso0);

    while (correr) {
        int socket_cliente = esperar_cliente(fd_servidor);
        if (socket_cliente < 0) {
            if (!correr) break;
            continue;
        }

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t)socket_cliente);
        //planificar(ruta_cfg, path_proceso0); // revisar ubicacion de esta funcion para estar seguras
        pthread_detach(hilo);
    }

    cerrar_servidor();
    return EXIT_SUCCESS;
}
