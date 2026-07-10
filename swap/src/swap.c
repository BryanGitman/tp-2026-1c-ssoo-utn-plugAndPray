#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <commons/log.h>
#include <commons/config.h>
#include <sys/mman.h>
#include <unistd.h>

#include <utils/hello.h> // declara crear_conexion, enviar_mensaje, liberar_conexion
#include <utils/protocolo.h>
t_log* logger = NULL; 
pthread_mutex_t mutex_logger = PTHREAD_MUTEX_INITIALIZER;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <swap.config>\n", prog);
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
    char* path_swap = config_get_string_value(cfg, "SWAP_FILE_PATH");
    //t_log_level log_level = log_level_from_string(config_get_string_value(cfg, "LOG_LEVEL"));

    logger = log_create("swap.log", "SWAP", true, LOG_LEVEL_DEBUG);
    //logger = log_create("swap.log", "SWAP", true, log_level);

    FILE *archivo= fopen(path_swap, "w+b"); //abre o crea el archivo para lectura o escritura, borra el contenido anterior si hay..
    //"se asume que inicia siempre libre, no siendo necesario que su contenido se tenga que limpiar"
    if(archivo==NULL){
        loggear_error(logger, &mutex_logger, "No se pudo abrir o crear el archivo de swap en %s", path_swap);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }
    int fd = fileno(archivo);
    //int fd = open(path_swap, O_RDWR | O_CREAT, 0664);

    if(ftruncate(fd, size_total) == -1){
       loggear_error(logger, &mutex_logger, "No se pudo truncar el archivo de swap a %d :(", size_total);
       fclose(archivo);
       config_destroy(cfg);
       pthread_mutex_lock(&mutex_logger);
       log_destroy(logger);
       pthread_mutex_unlock(&mutex_logger);
       return EXIT_FAILURE;
   }
    void *mappeo = mmap(NULL, size_total, PROT_WRITE | PROT_READ, MAP_SHARED, fd, 0);
    if(mappeo == MAP_FAILED){
        loggear_error(logger, &mutex_logger, "No se pudo mapear el archivo de swap en memoria");
        fclose(archivo);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }
    char *swap = (char*)mappeo;

    uint32_t cantidad_total_bloques = size_total / size_block;

    int socket_memory = crear_conexion(ip_memory, puerto_memory);
    if(socket_memory < 0){
        loggear_error(logger, &mutex_logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        munmap(mappeo, size_total);
        fclose(archivo);
        config_destroy(cfg);
        pthread_mutex_lock(&mutex_logger);
        log_destroy(logger);
        pthread_mutex_unlock(&mutex_logger);
        return EXIT_FAILURE;
    }

    loggear_info(logger, &mutex_logger, "## Conectado a Kernel Memory");

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_HELLO_SWAP;
    agregar_a_paquete(p, &size_block, sizeof(uint32_t));
    agregar_a_paquete(p, &size_total, sizeof(uint32_t));
    enviar_paquete(p, socket_memory);
    eliminar_paquete(p);

    while(1) {
        loggear_info(logger, &mutex_logger, "Esperando operación..");
        int cod_op=recibir_operacion(socket_memory); 
        loggear_info(logger, &mutex_logger, "Recibí una operación!");
        if (cod_op <= 0) {
            loggear_error(logger, &mutex_logger, "Conexión cerrada por Kernel Memory");
            break;
        }

        switch (cod_op) {
            case OP_ESCRIBIR_SWAP:{
                loggear_info(logger, &mutex_logger,"Llegó una petición de escritura");
                t_list* campos = recibir_paquete(socket_memory);
                if (!campos || list_size(campos) < 1) {
                    loggear_error(logger, &mutex_logger, "Escribir paquete mal formado");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    continue;
                }
                int32_t num_bloque = *(int32_t*) list_get(campos, 0);
                if(num_bloque<0){
                    loggear_info(logger, &mutex_logger,"No puedo escribir en un número de bloque negativo..No debo escribir nada!");
                }
                else
                {
                    if (!campos || list_size(campos) < 2) {
                    loggear_error(logger, &mutex_logger, "Escribir paquete mal formado");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    continue;
                    }

                    void* contenido = list_get(campos, 1);

                    if (num_bloque >= cantidad_total_bloques) {
                            loggear_error(logger, &mutex_logger, "Número de bloque inválido: %d", num_bloque);
                            list_destroy_and_destroy_elements(campos, free);
                            continue;
                    }

                    memcpy(swap +((uint32_t)num_bloque * size_block), contenido, size_block);
                    msync(swap +((uint32_t)num_bloque * size_block), size_block, MS_SYNC);
                }

                int op_escribir = OP_ESCRITO_SWAP;
                send(socket_memory, &op_escribir, sizeof(op_escribir), 0);
                
                loggear_info(logger, &mutex_logger, "## Escritura del bloque: %d", num_bloque);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }

            case OP_LEER_SWAP:{
                loggear_info(logger, &mutex_logger,"Llegó una petición de lectura");
                t_list* campos = recibir_paquete(socket_memory);
                if (!campos || list_size(campos) < 1) {
                    loggear_error(logger, &mutex_logger, "Leer paquete mal formado");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    continue;
                }
                int32_t num_bloque = *(int32_t*) list_get(campos, 0);

                if (num_bloque<0){
                    loggear_info(logger,&mutex_logger, "No sé a dónde tendría que leer un número de bloque negativo..");
                    int op_leido= OP_LEIDO_SWAP_SIN_SEGMENTOS;
                    send(socket_memory, &op_leido,sizeof(op_leido),0);
                }
                else{
                    if ((uint32_t)num_bloque >= cantidad_total_bloques) { //(?) se verifica en memoria para que no pase?
                        loggear_error(logger, &mutex_logger, "Número de bloque inválido: %d", num_bloque);
                        list_destroy_and_destroy_elements(campos, free);
                        continue;
                    }

                    void* contenido = malloc(size_block);
                    memcpy(contenido, swap +((uint32_t)num_bloque * size_block), size_block);

                    t_paquete* p = crear_paquete();
                    p->codigo_operacion = OP_LEIDO_SWAP;
                    agregar_a_paquete(p, contenido, size_block);
                    enviar_paquete(p, socket_memory);
                    eliminar_paquete(p);
                    free(contenido);
                }
                loggear_info(logger, &mutex_logger, "## Lectura del bloque: %d", num_bloque);
                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            default:
                loggear_warning(logger, &mutex_logger, "Operación desconocida: %d", cod_op);
                break;
        }
    }

    liberar_conexion(socket_memory); 
    config_destroy(cfg);
    munmap(mappeo, size_total);
    fclose(archivo);
    pthread_mutex_lock(&mutex_logger);
    log_destroy(logger);
    pthread_mutex_unlock(&mutex_logger);
    return EXIT_SUCCESS;

}
