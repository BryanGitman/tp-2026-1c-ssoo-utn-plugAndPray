#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/hello.h>  // iniciar_servidor, esperar_cliente, recibir_mensaje, crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h>
#include <stdint.h>

#include <utils/estructuras.h> // t_registros
#include <memory_stick_fc.h> // buscar_cpu_por_socket, manejar_desconexion_cpu, destruir_cpu

t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

int fd_servidor;
t_config* cfg = NULL;
void* memoria = NULL;

// tamanio global para que atender_cliente y futuros handlers puedan validar rangos
static uint32_t tamanio_memoria = 0;

// socket hacia Kernel Memory (global para poder notificarle eventos desde atender_cliente)
static int socket_memory_global = -1;

// mutex para proteger accesos concurrentes al buffer de memoria entre múltiples CPUs
static pthread_mutex_t mutex_memoria = PTHREAD_MUTEX_INITIALIZER;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <memory_stick.config> <tamaño>\n", prog);
}

static int correr = 1;

static pthread_mutex_t mutex_cerrar = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_correr = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t mutex_fd_servidor = PTHREAD_MUTEX_INITIALIZER;


static int ya_cerrado = 0;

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

    if (fd > 0) { shutdown(fd, SHUT_RDWR); close(fd); }

    if (listaCPUsConectados) {
        pthread_mutex_lock(&mutexCPUsConectados);
        t_list* copia = listaCPUsConectados;
        listaCPUsConectados = NULL;
        pthread_mutex_unlock(&mutexCPUsConectados); 

        list_destroy_and_destroy_elements(copia, destruir_cpu);
    }

    if (memoria) {
        free(memoria);
        memoria = NULL;
    }

    if (cfg) {
        config_destroy(cfg);
        cfg = NULL;
    }

    //hay que alamcenar primero el log antes de destruirlo
    //y el logger se destruye a lo ultimo siempre para que nada mas loguee
}

void sigint(int signum) {
    loggear_info(logger, &mutex_logger, "Cerrando MEMORY_STICK por SIGINT...");
    pthread_mutex_lock(&mutex_correr);
    correr = 0;
    pthread_mutex_unlock(&mutex_correr);

    // --- Cerrar socket del servidor ---

    cerrar_servidor();
    if (logger) {
        loggear_info(logger, &mutex_logger, "MEMORY_STICK cerrado correctamente.");
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        logger = NULL;
        pthread_mutex_unlock(&mutex_logger);
    }
    exit(EXIT_SUCCESS);
}

void *atender_servidor(void *arg)
{
    int sock = (intptr_t) arg;

     // Esperar mensajes/respuestas del Memory
    while(1) {
        int op = recibir_operacion(sock); //bloquea hasta recibir el codigo de operacion
        if(op <= 0) {
            if(seguir_corriendo()) {
                loggear_error(logger, &mutex_logger, "Conexión cerrada por el Kernel Memory");
                cerrar_servidor();
                if (logger) {
                    loggear_info(logger, &mutex_logger, "MEMORY_STICK cerrado correctamente.");
                    pthread_mutex_lock(&mutex_logger);
                    log_destroy(logger);
                    logger = NULL;
                    pthread_mutex_unlock(&mutex_logger);
                }
                exit(EXIT_FAILURE);
            }
            break; 
        }

        switch(op) {
            case OP_MENSAJE: {
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    loggear_error(logger, &mutex_logger, "OP_MENSAJE mal formado desde Kernel Memory");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }

                char* mensaje = list_get(campos, 0);  // string que mandó el Memory

                loggear_info(logger, &mutex_logger, "## Lectura realizada: %s", mensaje);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock=%d", op, sock);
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

    int op = recibir_operacion(sock);
    if (op <= 0) {
        loggear_info(logger, &mutex_logger, "Cliente se desconecta antes (sock=%d)", sock);
        shutdown(sock, SHUT_RDWR);
        close(sock);
        return NULL;
    }

    // ------------- HANDSHAKE INICIAL -------------
    switch (op) {
        case OP_HELLO_CPU: {
            
            t_list* valores = recibir_paquete(sock);
            uint32_t id_cpu = *(uint32_t*) list_get(valores, 0);
            list_destroy_and_destroy_elements(valores, free);
            
            t_cpu* cpu = malloc(sizeof(t_cpu));
            cpu->socket = sock;
            cpu->id = id_cpu;
            cpu->estaOcupada = false;

            pthread_mutex_lock(&mutexCPUsConectados);
            list_add(listaCPUsConectados, cpu);
            pthread_mutex_unlock(&mutexCPUsConectados);

            loggear_info(logger, &mutex_logger,"## CPU %d Conectada", id_cpu);

            break;
        }

        default:
            loggear_warning(logger, &mutex_logger, "Operación HELLO desconocida (%d) en sock=%d", op, sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            return NULL;
    }

    // ------------- LOOP PRINCIPAL -------------
    // cada CPU conectada queda en este loop; cuando lleguen operaciones
    // (lectura, escritura, etc.) se agregan como cases acá
    while (1) {
        op = recibir_operacion(sock);

        if (op <= 0) {
            loggear_info(logger, &mutex_logger, "Cliente desconectado (sock=%d)", sock);
            manejar_desconexion_cpu(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        // agregar cases según las operaciones que defina el protocolo CPU <-> Memory Stick
        // por ej: OP_LEER_MEMORIA, OP_ESCRIBIR_MEMORIA, etc.
        // el acceso al buffer 'memoria' siempre debe hacerse con pthread_mutex_lock(&mutex_memoria)
        switch (op) {
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida (%d) en sock=%d", op, sock);
                break;
        }
    }

    return NULL;
}

int main(int argc, char** argv){
    if(argc < 3){ uso(argv[0]); return EXIT_FAILURE; }


    // argv[0] = nombre del programa
    const char* ruta_cfg   = argv[1]; // archivo de configuración
    //const int* tamanio = argv[2]; // tamaño de memoria

    //reservamos memoria
    tamanio_memoria = (uint32_t) atoi(argv[2]);  //convierte string a entero
    if(tamanio_memoria <= 0) {
        fprintf(stderr, "Tamaño de memoria inválido: %s\n", argv[2]);
        return EXIT_FAILURE;
    }
    memoria = malloc(tamanio_memoria);
    memset(memoria, 0, tamanio_memoria); // inicializa toda la memoria
    
    //creamos el config
    cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }


    char* ip_memory = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");


    logger = log_create("memory_stick.log", "MEMORY_STICK", true, LOG_LEVEL_DEBUG);

    //conexion con Memory
    int socket_memory = crear_conexion(ip_memory, puerto_memory);
    if(socket_memory < 0){
        loggear_error(logger, &mutex_logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }
    loggear_info(logger, &mutex_logger, "## Conectado a Kernel Memory. IP: %s, Puerto: %s", ip_memory, puerto_memory);

    // guardar socket global para poder notificar eventos a Memory desde atender_cliente
    socket_memory_global = socket_memory;

    // Handshake
    char* ip = config_get_string_value(cfg, "IP_STICK");
    char* puerto = config_get_string_value(cfg, "PUERTO_ESCUCHA");

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_HELLO_STICK;
    agregar_a_paquete(p, &tamanio_memoria, sizeof(tamanio_memoria));
    agregar_a_paquete(p, ip, strlen(ip) + 1);
    agregar_a_paquete(p, puerto, strlen(puerto) + 1);
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);

    pthread_t hilo_cliente;
    pthread_create(&hilo_cliente, NULL, atender_servidor, (void*)(intptr_t)socket_memory);
    pthread_detach(hilo_cliente);

    listaCPUsConectados = list_create();

    loggear_info(logger, &mutex_logger, "Iniciando servidor Memory Stick...");
    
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

    // loop principal: acepta conexiones de cualquier CPU que Memory le indique conectarse
    // cada CPU conectada queda atendida en su propio hilo (atender_cliente)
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
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t)socket_cliente);
        pthread_detach(hilo);
    }

    cerrar_servidor();
    if (logger) {
        loggear_info(logger, &mutex_logger, "MEMORY_STICK cerrado correctamente.");
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        logger = NULL;
        pthread_mutex_unlock(&mutex_logger);
    }
    return EXIT_SUCCESS;
}