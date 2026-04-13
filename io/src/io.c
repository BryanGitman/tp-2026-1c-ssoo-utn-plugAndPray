#include <stdio.h>
#include <stdlib.h>
#include <string.h>  
#include <commons/log.h>
#include <commons/config.h>
#include <utils/hello.h> // declara crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h> 


// logger global usado por utils
//t_log* logger = NULL;


static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <io.config> <path_tipo>", prog);
}


int main(int argc, char** argv){
    if(argc < 3){ uso(argv[0]); return 1; }


    // argv[0] = nombre del programa
    const char* ruta_cfg   = argv[1]; // archivo de configuración
    const char* path_tipo = argv[2]; // archivo de query a ejecutar

    //creamos el config
    t_config* cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return 1; }


    char* ip_kernel_schedule = config_get_string_value(cfg, "IP_SCHEDULE");
    char* puerto_kernel_schedule = config_get_string_value(cfg, "PUERTO_SCHEDULE");


    logger = log_create("io.log", "IO", true, LOG_LEVEL_DEBUG);

    //conexion con Kernel Schedule
    int socket_kernel_schedule = crear_conexion(ip_kernel_schedule, puerto_kernel_schedule);
    if(socket_kernel_schedule < 0){
        log_error(logger, "No pude conectar a Kernel Schedule  %s:%s", ip_kernel_schedule, puerto_kernel_schedule);
        config_destroy(cfg);
        log_destroy(logger);
        return 1;
    }
    log_info(logger, "Conexión a Kernel Schedule exitosa. IP: %s, Puerto: %s", ip_kernel_schedule, puerto_kernel_schedule);

    // Handshake
    int op_io = OP_HELLO_IO;
    send(socket_kernel_schedule, &op_io, sizeof(op_io), 0);


    // Path y Prioridad
    t_paquete* solicitud = crear_paquete();
    solicitud->codigo_operacion = OP_HELLO_IO;
    agregar_a_paquete(solicitud, (void*)path_tipo, strlen(path_tipo)+1); // strlen(path_query) devuelve la cantidad de caracteres sin contar el '\0' (por eso el +1)
    enviar_paquete(solicitud, socket_kernel_schedule); //serializo el paquete y lo envio a master
    eliminar_paquete(solicitud); //libera la memoria usada por el paquete
    
     // Esperar mensajes/respuestas del Master
    while (1) {
        int cod_op = recibir_operacion(socket_kernel_schedule);
        if (cod_op <= 0) {
            log_error(logger, "Conexión cerrada por Kernel Scheduler");
            break;
        }

        switch (cod_op) {

            case OP_TIPO_STDIN: {
                t_list* campos = recibir_paquete(socket_kernel_schedule);
                int pid        = *(int*) list_get(campos, 0);
                int tam        = *(int*) list_get(campos, 1);

                log_info(logger, "## PID: %d - Inicio de IO", pid);
                log_info(logger, "## PID: %d - Ingrese %d caracteres:", pid, tam);

                char* buffer = calloc(tam + 1, sizeof(char));
                fgets(buffer, tam + 2, stdin);
                buffer[tam] = '\0';

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                agregar_a_paquete(resp, buffer, tam);
                enviar_paquete(resp, socket_kernel_schedule);
                eliminar_paquete(resp);
                free(buffer);

                log_info(logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_TIPO_STDOUT: {
                t_list* campos  = recibir_paquete(socket_kernel_schedule);
                int pid         = *(int*)  list_get(campos, 0);
                char* contenido = (char*)  list_get(campos, 1);

                log_info(logger, "## PID: %d - Inicio de IO", pid);
                log_info(logger, "## PID: %d - %s", pid, contenido);

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                enviar_paquete(resp, socket_kernel_schedule);
                eliminar_paquete(resp);

                log_info(logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_TIPO_SLEEP: {
                t_list* campos = recibir_paquete(socket_kernel_schedule);
                int pid        = *(int*) list_get(campos, 0);
                int tiempo_ms  = *(int*) list_get(campos, 1);

                log_info(logger, "## PID: %d - Inicio de IO", pid);
                log_info(logger, "## PID: %d - Haciendo sleep por %d milisegundos.", pid, tiempo_ms);

                usleep(tiempo_ms * 1000);

                t_paquete* resp = crear_paquete();
                resp->codigo_operacion = OP_BYE_IO;
                agregar_a_paquete(resp, &pid, sizeof(int));
                enviar_paquete(resp, socket_kernel_schedule);
                eliminar_paquete(resp);

                log_info(logger, "## PID: %d - Fin de IO", pid);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            default:
                log_warning(logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }

    // Liberar recursos si salimos del loop
    liberar_conexion(socket_kernel_schedule);
    config_destroy(cfg);
    log_destroy(logger);
    return 0;
}
