/* pk_tools: a small C tool library standing in for "the C code you already have".
 *
 * Ownership rules (the whole FFI contract in four lines):
 *   - pk_tool_open returns a handle the caller owns; release it with pk_tool_close.
 *   - pk_tool_run allocates *out with malloc; release it with pk_string_free, nothing else.
 *   - Input strings are borrowed for the duration of the call only.
 *   - Every function tolerates NULL where it can (close, free); run reports PK_ERR_NULL.
 */
#ifndef PK_TOOLS_H
#define PK_TOOLS_H

#ifdef __cplusplus
extern "C" {
#endif

typedef struct pk_tool pk_tool;

typedef enum pk_status {
    PK_OK = 0,
    PK_ERR_NULL = 1,
    PK_ERR_EMPTY_INPUT = 2,
    PK_ERR_TOO_LONG = 3,
    PK_ERR_ALLOC = 4
} pk_status;

/* Longest input, in bytes, that pk_tool_run accepts. */
#define PK_MAX_INPUT 4096

/* Tools: "digest" (FNV-1a 64-bit fingerprint) and "upper" (ASCII upper-casing).
 * Returns NULL for an unknown name. */
pk_tool *pk_tool_open(const char *name);

/* Safe to call with NULL. */
void pk_tool_close(pk_tool *tool);

/* Runs the tool on a NUL-terminated input. On PK_OK, *out holds a malloc'd,
 * NUL-terminated string. On any other status, *out is set to NULL. */
pk_status pk_tool_run(const pk_tool *tool, const char *input, char **out);

/* Frees a string returned through pk_tool_run. Safe to call with NULL. */
void pk_string_free(char *s);

/* A static, human-readable message for a status code. Never freed. */
const char *pk_status_message(pk_status status);

#ifdef __cplusplus
}
#endif

#endif /* PK_TOOLS_H */
