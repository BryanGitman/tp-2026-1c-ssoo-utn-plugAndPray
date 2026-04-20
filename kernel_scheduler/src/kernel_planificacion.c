#include <kernel_planificacion.h>
#include "utils/estructuras.h"

void inicializar_planificacion(const char* ruta_cfg, const char* path_proceso0) {

    t_config* config = config_create((char*)ruta_cfg);
    if(!config){ fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    t_list* colas_algoritmos = config_get_array_value(config, "QUEUES_ALGORITHMS");

    planificador_largo_plazo();
}