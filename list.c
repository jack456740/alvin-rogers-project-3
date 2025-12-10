#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <string.h>
#include "list.h"

// Insert user at head IF username is not already present.
struct node* insertFirstU(struct node *head, int socket, char *username) {

    if (findU(head, username) != NULL) {
        printf("Duplicate: %s\n", username);
        return head;
    }

    struct node *link = malloc(sizeof(struct node));
    if (!link) {
        perror("malloc failed");
        return head;
    }

    // Safe copy (prevent overflow)
    strncpy(link->username, username, 29);
    link->username[29] = '\0';

    link->socket = socket;
    link->next = head;

    return link;
}

// Find user by username
struct node* findU(struct node *head, char* username) {

    struct node *current = head;

    while (current != NULL) {
        if (strcmp(current->username, username) == 0)
            return current;
        current = current->next;
    }

    return NULL;
}

