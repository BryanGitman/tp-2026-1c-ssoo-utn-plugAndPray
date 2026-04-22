#ifndef REGISTROS_H
#define REGISTROS_H

#include <stdint.h>

typedef struct {
    uint32_t PC;

    uint8_t AX; // registro numerico de proposito general
    uint8_t BX;
    uint8_t CX;
    uint8_t DX;

    uint32_t EAX;
    uint32_t EBX;
    uint32_t ECX;
    uint32_t EDX; //

    uint32_t SI; // contiene la direccion logica de memoria de origen
    uint32_t DI; // contiene la direccion logica de memoria de destino

} t_registros;


//void inicializar_registros(t_registros* r); // pone todos los valores de los registros en cero

#endif