#ifndef CPU_INSTRUCCIONES_H
#define CPU_INSTRUCCIONES_H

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

#endif