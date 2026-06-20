#include <stdio.h>
#include <stdlib.h>
#include <string.h>  
#include <commons/log.h>
#include <commons/config.h>
#include <utils/hello.h> // declara crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h> 
#include <unistd.h> //biblioteca para usar sleep
#include <utils/estructuras.h> // t_registros

t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <io.config> <tipo> <id>", prog);
}

int main(int argc, char** argv){
    if(argc < 4){ uso(argv[0]); return EXIT_FAILURE; }

    // argv[0] = nombre del programa
    const char* ruta_cfg   = argv[1]; // archivo de configuración
    const char* tipo = argv[2]; // archivo de io a ejecutar
    uint32_t id_io = (uint32_t) atoi(argv[3]); // ID de la IO

    //creamos el config
    t_config* cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* ip_kernel_scheduler = config_get_string_value(cfg, "IP_SCHEDULE");
    char* puerto_kernel_scheduler = config_get_string_value(cfg, "PUERTO_SCHEDULE");

    logger = log_create("io.log", "IO", true, LOG_LEVEL_DEBUG);

    //conexion con Kernel Schedule
    int socket_kernel_scheduler = crear_conexion(ip_kernel_scheduler, puerto_kernel_scheduler);
    if(socket_kernel_scheduler < 0){
        loggear_error(logger, &mutex_logger, "No pude conectar a Kernel Schedule  %s:%s", ip_kernel_scheduler, puerto_kernel_scheduler);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }
    loggear_info(logger, &mutex_logger, "## Conectado a Kernel Scheduler");

    int op_tipo;
    if (strcmp(tipo, "STDIN") == 0)       op_tipo = OP_TIPO_STDIN;
    else if (strcmp(tipo, "STDOUT") == 0) op_tipo = OP_TIPO_STDOUT;
    else if (strcmp(tipo, "SLEEP") == 0)  op_tipo = OP_TIPO_SLEEP;
    else { loggear_error(logger, &mutex_logger, "Tipo inválido de IO");
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE; }

    //handshake con tipo + id de IO
    int op_hello_io = OP_HELLO_IO;
    send(socket_kernel_scheduler, &op_hello_io, sizeof(op_hello_io), 0);
    
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ID_IO;
    agregar_a_paquete(p, &op_tipo, sizeof(int));
    agregar_a_paquete(p, &id_io,   sizeof(uint32_t));
    enviar_paquete(p, socket_kernel_scheduler);
    eliminar_paquete(p);

    //send(socket_kernel_scheduler, &op_tipo, sizeof(op_tipo), 0);

    // Esperar mensajes/respuestas del kernel scheduler
    while (1) {
        int cod_op = recibir_operacion(socket_kernel_scheduler);

        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Scheduler");
            break;
        }

        switch (cod_op) {
            case OP_TIPO_STDIN: {
                t_list* campos = recibir_paquete(socket_kernel_scheduler);
                int pid        = *(int*) list_get(campos, 0);
                int tam        = *(int*) list_get(campos, 1);

                loggear_info(logger, &mutex_logger, "## PID: %d - Inicio de IO", pid);
                loggear_info(logger, &mutex_logger, "## PID: %d - Ingrese %d caracteres:", pid, tam);

                char* buffer = calloc(tam + 1, sizeof(char));
                fgets(buffer, tam + 2, stdin);

                char* newline = strchr(buffer, '\n');
                if (newline) *newline = '\0';

                buffer[tam] = '\0';

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                agregar_a_paquete(resp, buffer, tam);
                enviar_paquete(resp, socket_kernel_scheduler);
                eliminar_paquete(resp);
                free(buffer);

                loggear_info(logger, &mutex_logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_TIPO_STDOUT: {
                t_list* campos  = recibir_paquete(socket_kernel_scheduler);
                int pid         = *(int*)  list_get(campos, 0);
                char* contenido = (char*)  list_get(campos, 1);

                loggear_info(logger, &mutex_logger, "## PID: %d - Inicio de IO", pid);
                loggear_info(logger, &mutex_logger, "## PID: %d - %s", pid, contenido);

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                enviar_paquete(resp, socket_kernel_scheduler);
                eliminar_paquete(resp);

                loggear_info(logger, &mutex_logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_TIPO_SLEEP: {
                t_list* campos = recibir_paquete(socket_kernel_scheduler);
                int pid        = *(int*) list_get(campos, 0);
                int tiempo_ms  = *(int*) list_get(campos, 1);

                loggear_info(logger, &mutex_logger, "## PID: %d - Inicio de IO", pid);
                loggear_info(logger, &mutex_logger, "## PID: %d - Haciendo sleep por %d milisegundos.", pid, tiempo_ms);

                usleep(tiempo_ms * 1000);

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                enviar_paquete(resp, socket_kernel_scheduler);
                eliminar_paquete(resp);

                loggear_info(logger, &mutex_logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }

    // Liberar recursos si salimos del loop
    liberar_conexion(socket_kernel_scheduler);
    config_destroy(cfg);
    pthread_mutex_lock(&mutex_logger);
    log_destroy(logger);
    pthread_mutex_unlock(&mutex_logger);
    return EXIT_SUCCESS;
}
