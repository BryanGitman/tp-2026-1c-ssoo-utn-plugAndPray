#ifndef CPU_CICLO_INSTRUCCION_H
#define CPU_CICLO_INSTRUCCION_H

#include <stdint.h>
#include <stdbool.h>
#include <commons/log.h>
#include <utils/hello.h>
#include <utils/protocolo.h>

#include <cpu_registros.h>

typedef enum {
    INSTR_NOOP,
    INSTR_SET,
    INSTR_MOV_IN,
    INSTR_MOV_OUT,
    INSTR_SUM,
    INSTR_SUB,
    INSTR_JNZ,
    INSTR_COPY_MEM,
    
// Syscalls
    INSTR_MUTEX_CREATE,
    INSTR_MUTEX_LOCK,
    INSTR_MUTEX_UNLOCK,
    INSTR_MEM_ALLOC,
    INSTR_MEM_FREE,
    INSTR_SLEEP,
    INSTR_STDOUT,
    INSTR_STDIN,
    INSTR_INIT_PROC,
    INSTR_EXIT,
    INSTR_DESCONOCIDA
} tipo_instruccion;

typedef struct {
    tipo_instruccion tipo;
    char* operando1;
    char* operando2;
} t_instruccion_decodificada;

// ya definido en utils en otra rama pero todavia no hicimos merge ------
struct segmento {
    uint32_t id;
    uint32_t base;
    uint32_t limite;
};
typedef struct segmento t_segmento;

struct contexto_ejecucion {
    uint32_t pid;
    t_registros* registros;
    t_list* tabla_segmentos;
};
typedef struct contexto_ejecucion t_contexto_ejecucion; //-------

// FETCH
char* fetch(int socket_memory, uint32_t pid, uint32_t pc);

// DECODE
t_instruccion_decodificada decode(char* instruccion_string);
void destruir_instruccion(t_instruccion_decodificada* instr);

// EXECUTE
bool es_syscall(tipo_instruccion tipo);

void syscall_avisar_scheduler(t_instruccion_decodificada instr, int socket_scheduler);

void ejecutar_noop();
void ejecutar_set(char* operando1, char* operando2, t_registros* regs);
void ejecutar_mov_in(char* operando1, t_registros* regs);
void ejecutar_mov_out(char* operando1, t_registros* regs);
void ejecutar_sum(char* operando1, char* operando2, t_registros* regs);
void ejecutar_sub(char* operando1, char* operando2, t_registros* regs);
void ejecutar_jnz(char* operando1, char* operando2, t_registros* regs);
void ejecutar_copy_mem(char* operando1, t_registros* regs);

void ejecutar_instruccion(t_instruccion_decodificada instr, t_registros* regs, uint32_t pid);

void execute(t_instruccion_decodificada instr, t_registros* regs, uint32_t pid, int socket_scheduler);


#endif