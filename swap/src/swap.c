#include <stdio.h>
#include <stdlib.h>
#include <string.h>  
#include <commons/log.h>
#include <commons/config.h>
#include <utils/hello.h> // declara crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h>
t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <swap.config> ", prog);
}


int main(int argc, char* argv[]) {
    if (argc < 2) { uso(argv[0]); return EXIT_FAILURE; }

    const char* ruta_cfg = argv[1];

    //creamos el config
    t_config* cfg = config_create((char*)ruta_cfg);
    if(!cfg){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* ip_memory = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");
    uint32_t size_block = config_get_int_value(cfg, "BLOCK_SIZE");
    uint32_t size_total = config_get_int_value(cfg, "SWAP_FILE_SIZE");

    logger = log_create("swap.log", "SWAP", true, LOG_LEVEL_DEBUG);

    int socket_memory = crear_conexion(ip_memory, puerto_memory);
    if(socket_memory < 0){
        loggear_error(logger, &mutex_logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }

    loggear_info(logger, &mutex_logger, "## Conectado a Kernel Memory");

    int op_swap = OP_HELLO_SWAP;
    send(socket_memory, &op_swap, sizeof(op_swap), 0);

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_SWAP_SIZES;
    agregar_a_paquete(p, &size_block, sizeof(uint32_t));
    agregar_a_paquete(p, &size_total, sizeof(uint32_t));
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);

    while(1) {
        int cod_op=recibir_operacion(socket_memory); 
        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Memory");
            break;
        }

        switch (cod_op) {
            //cases para operaciones del swap
            
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }

    liberar_conexion(socket_memory); 
    config_destroy(cfg);
    pthread_mutex_lock(&mutex_logger);
    log_destroy(logger);
    pthread_mutex_unlock(&mutex_logger);
    return EXIT_SUCCESS;

}
