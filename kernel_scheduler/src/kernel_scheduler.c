#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/hello.h>  // iniciar_servidor, esperar_cliente, recibir_mensaje, crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h>
#include <stdint.h>
#include <utils/estructuras.h> 

#include <kernel_scheduler_desconexion.h>
#include <kernel_planificacion.h>

t_config *cfg = NULL;

int fd_servidor;
int socket_memory = 0;

t_io* buscar_io_por_tipo(int tipo) {
    pthread_mutex_lock(&mutexListaIOs);
    t_io* encontrada = NULL;
    for (int i = 0; i < list_size(listaIOs); i++) {
        t_io* io = list_get(listaIOs, i);
        if (io->tipo == tipo) {
            encontrada = io;
            break;
        }
    }
    pthread_mutex_unlock(&mutexListaIOs);
    return encontrada;
}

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

    //hay que alamcenar primero el log antes de destruirlo
    //y el logger se destruye a lo ultimo siempre para que nada mas loguee
    if (logger) {
        log_info(logger, "KERNEL SCHEDULER cerrado correctamente.");
        log_destroy(logger);
        logger = NULL;
    }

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
                case OP_DEVOLVER_CONTEXTO: {
                    // recibo el pcb q se estaba ejecutanding
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                
                if (bsod_activo) {
                    sem_post(&sem_cpus_terminadas); // aviso q la cpu termino :D
                }
                list_destroy_and_destroy_elements(campos, free);
                break;
                }
                case OP_SYSCALL_CPU: {
                    // recibo la syscall que se estaba ejecutando
                    t_list* campos = recibir_paquete(sock);
                    uint32_t pid = *(uint32_t*) list_get(campos, 0);
                    tipo_instruccion tipo_syscall = *(tipo_instruccion*) list_get(campos, 1);

                    log_info(logger, "PID: %u - Syscall recibida: %d", pid, tipo_syscall);

                    int cod_op_contexto = recibir_operacion(sock);
                    if (cod_op_contexto != OP_DEVOLVER_CONTEXTO) {
                        log_error(logger, "Error: se esperaba OP_DEVOLVER_CONTEXTO después de OP_SYSCALL_CPU, pero se recibió %d", cod_op_contexto);
                        list_destroy_and_destroy_elements(campos, free);
                        break;
                    }
                    t_list* campos_contexto = recibir_paquete(sock);
                    

                    // falta agregar a la cola de syscalls para que el planificador las atienda
                    // push_cola_mutex(cola_syscalls, syscall); // falta crear esta cola y definir bien la estructura de syscall
                    switch (tipo_syscall)
                    {
                        case INSTR_INIT_PROC: {
                            if (list_size(campos) < 4) {
                                if (campos) list_destroy_and_destroy_elements(campos, free);
                                break;
                            }
                            char* path = (char*) list_get(campos, 2); // ya es string, no desreferenciar
                            uint32_t prioridad = *(uint32_t*)list_get(campos, 3);

                            crear_proceso(path, prioridad, socket_memory); // el Scheduler arma el PCB

                            list_destroy_and_destroy_elements(campos, free);
                            break;
                        }     

                        case INSTR_STDIN: {
                            //recibimos parametros, falta el contexto tmb
                            int dir_logica = *(int*) list_get(campos, 2);
                            int tamanio    = *(int*) list_get(campos, 3);

                            t_io* io = buscar_io_por_tipo(OP_TIPO_STDIN); 
                            if (io == NULL) {
                                log_error(logger, "No hay IO de tipo STDIN conectada");
                                list_destroy_and_destroy_elements(campos, free);
                                break;
                            }

                            //enviamos el paquete
                            t_paquete* p = crear_paquete();
                            p->codigo_operacion = OP_TIPO_STDIN;
                            agregar_a_paquete(p, &pid,     sizeof(int));
                            agregar_a_paquete(p, &tamanio, sizeof(int));
                            enviar_paquete(p, io->socket);
                            eliminar_paquete(p);

                            //hay que ver la forma de como guardamos la direccion logica para el retorno de la io
                            //porque le tenemos que dar esa direccion y tamaño al kernel memory

                            //aca viene lo de mover este proceso al estado block

                            list_destroy_and_destroy_elements(campos, free);
                            break;

                        }
                        case INSTR_STDOUT: {
                            //recibimos parametros y pid de cpu, falta el contexto tmb
                            int dir_logica   = *(int*) list_get(campos, 2);
                            int tamanio      = *(int*) list_get(campos, 3);

                            //aca hay que pedirle los bytes al kernel memory de la direccion logica y el tamaño
                            //que nos paso cpu

                            char* contenido = NULL; //esto despues va a ser lo que nos devuelva KM

                            t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT); 
                            if (io == NULL) {
                                log_error(logger, "No hay IO de tipo STDOUT conectada");
                                list_destroy_and_destroy_elements(campos, free);
                                break;
                            }
                            
                            //enviamos el paquete
                            t_paquete* p = crear_paquete();
                            p->codigo_operacion = OP_TIPO_STDOUT;
                            agregar_a_paquete(p, &pid,      sizeof(int));
                            agregar_a_paquete(p, contenido, tamanio);
                            enviar_paquete(p, io->socket);
                            eliminar_paquete(p);

                            //mover proceso a block

                            //vamos a tener que hacer un list destroy para el paquete q recibimos de KM
                            list_destroy_and_destroy_elements(campos, free);
                            break;

                        }
                        case INSTR_SLEEP: {
                            //recibimos parametros y pid de cpu, falta el contexto tmb
                            int tiempo_ms  = *(int*) list_get(campos, 2);

                            t_io* io = buscar_io_por_tipo(OP_TIPO_SLEEP); 
                            if (io == NULL) {
                                log_error(logger, "No hay IO de tipo SLEEP conectada");
                                list_destroy_and_destroy_elements(campos, free);
                                break;
                            }

                            t_paquete* p = crear_paquete();
                            p->codigo_operacion = OP_TIPO_SLEEP;
                            agregar_a_paquete(p, &pid,       sizeof(int));
                            agregar_a_paquete(p, &tiempo_ms, sizeof(int));
                            enviar_paquete(p, io->socket);
                            eliminar_paquete(p);

                            //aca viene lo de mover el proceso al estado block

                            list_destroy_and_destroy_elements(campos, free);
                            break;

                        }
                        default: {
                            log_warning(logger, "Operación desconocida (%d) en sock=%d", op, sock);
                            break;
                        }
                    }

                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }
            
                default: {
                    log_warning(logger, "Operación desconocida (%d) en sock=%d", op, sock);
                    break;
                }
            }
        }
        else if (esIO){
            switch(op){
                case OP_BYE_IO: {
                    t_list* campos = recibir_paquete(sock);
                    int pid        = *(int*) list_get(campos, 0);

                    //buscamos el tipo de io que nos esta devolviendo a traves del socket de la conexion 
                    pthread_mutex_lock(&mutexListaIOs); 
                    t_io* io_actual = NULL;
                    for (int i = 0; i < list_size(listaIOs); i++) {
                        t_io* io = list_get(listaIOs, i);
                        if (io->socket == sock) {
                            io_actual = io;
                            break;
                        }
                    }
                    pthread_mutex_unlock(&mutexListaIOs); 

                    if(io_actual->tipo == OP_TIPO_STDIN){
                        //solo la io de tipo stdin nos va a devolver algo mas que el pid
                        //por lo cual debemos deserializar el campo 1 si es de este tipo de io
                        char* datos = (char*) list_get(campos, 1);

                        //aca le tenemos que enviar los datos, el tamaño y la direccion logica a kernel memory para que los guarde

                    }

                    log_info(logger, "## (%d) finalizó IO y pasa a READY / SUSP. READY", pid);
                    list_destroy_and_destroy_elements(campos, free);
                    break;
                }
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

    listaCPUsConectados = list_create();
    listaIOs= list_create();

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
