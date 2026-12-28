#include "pk_tools.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef enum pk_kind { PK_KIND_DIGEST, PK_KIND_UPPER } pk_kind;

struct pk_tool {
    pk_kind kind;
};

pk_tool *pk_tool_open(const char *name) {
    pk_kind kind;
    if (name == NULL) {
        return NULL;
    }
    if (strcmp(name, "digest") == 0) {
        kind = PK_KIND_DIGEST;
    } else if (strcmp(name, "upper") == 0) {
        kind = PK_KIND_UPPER;
    } else {
        return NULL;
    }
    pk_tool *tool = malloc(sizeof *tool);
    if (tool != NULL) {
        tool->kind = kind;
    }
    return tool;
}

void pk_tool_close(pk_tool *tool) {
    free(tool);
}

static uint64_t fnv1a64(const char *s, size_t len) {
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; i++) {
        h ^= (unsigned char)s[i];
        h *= 1099511628211ULL;
    }
    return h;
}

pk_status pk_tool_run(const pk_tool *tool, const char *input, char **out) {
    if (out == NULL) {
        return PK_ERR_NULL;
    }
    *out = NULL;
    if (tool == NULL || input == NULL) {
        return PK_ERR_NULL;
    }
    size_t len = strlen(input);
    if (len == 0) {
        return PK_ERR_EMPTY_INPUT;
    }
    if (len > PK_MAX_INPUT) {
        return PK_ERR_TOO_LONG;
    }

    char *result;
    if (tool->kind == PK_KIND_DIGEST) {
        result = malloc(40);
        if (result == NULL) {
            return PK_ERR_ALLOC;
        }
        snprintf(result, 40, "fnv1a64:%016llx:%zu", (unsigned long long)fnv1a64(input, len), len);
    } else {
        result = malloc(len + 1);
        if (result == NULL) {
            return PK_ERR_ALLOC;
        }
        for (size_t i = 0; i < len; i++) {
            char c = input[i];
            result[i] = (c >= 'a' && c <= 'z') ? (char)(c - 'a' + 'A') : c;
        }
        result[len] = '\0';
    }
    *out = result;
    return PK_OK;
}

void pk_string_free(char *s) {
    free(s);
}

const char *pk_status_message(pk_status status) {
    switch (status) {
    case PK_OK:
        return "ok";
    case PK_ERR_NULL:
        return "null argument";
    case PK_ERR_EMPTY_INPUT:
        return "empty input";
    case PK_ERR_TOO_LONG:
        return "input longer than PK_MAX_INPUT";
    case PK_ERR_ALLOC:
        return "out of memory";
    default:
        return "unknown status";
    }
}
