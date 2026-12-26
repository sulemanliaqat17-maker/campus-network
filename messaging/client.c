/* campus_client_fixed.c
   Fixed Campus client:
   - Implements Option 2 (view received messages) using a thread-safe message store.
   - UDP listener uses SO_REUSEADDR.
   - tcp_receiver and udp_listener add messages to store (and still print).
   - Notes: For admin broadcast to work across hosts, server must send to the network's
     broadcast address and set SO_BROADCAST. Testing on localhost may require unicast.
*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>

#include <pthread.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <time.h>

#define SERVER_IP "127.0.0.1"
#define TCP_PORT 5000
#define UDP_PORT 6000

#define BUF_SIZE 1024
#define NAME_LEN 32
#define MAX_MESSAGES 1000

/* ANSI color macros */
#define CLR_RESET   "\033[0m"
#define CLR_YELLOW  "\033[33m"
#define CLR_GREEN   "\033[32m"
#define CLR_RED     "\033[31m"
#define CLR_BLUE    "\033[34m"
#define CLR_CYAN    "\033[36m"
#define CLR_MAGENTA "\033[35m"
#define CLR_BOLD    "\033[1m"

char CAMPUS[NAME_LEN];
char PASS[64];
int tcp_sock = -1;

/* Simple timestamp helper */
static void time_prefix(char *buf, size_t sz) {
    time_t t = time(NULL);
    struct tm tm;
    localtime_r(&t, &tm);
    strftime(buf, sz, "%Y-%m-%d %H:%M:%S", &tm);
}

/* Message store (thread-safe) */
typedef enum { SRC_TCP, SRC_ADMIN_UDP } msg_source_t;
typedef struct {
    char ts[32];
    msg_source_t src;
    char text[BUF_SIZE];
} msg_t;

static msg_t messages[MAX_MESSAGES];
static int msg_count = 0;
static pthread_mutex_t msg_mutex = PTHREAD_MUTEX_INITIALIZER;

/* Add message to store (thread-safe). If full, drops oldest. */
void add_message(msg_source_t src, const char *text) {
    pthread_mutex_lock(&msg_mutex);
    if (msg_count >= MAX_MESSAGES) {
        /* shift left (drop oldest) */
        memmove(messages, messages + 1, sizeof(msg_t) * (MAX_MESSAGES - 1));
        msg_count = MAX_MESSAGES - 1;
    }
    time_prefix(messages[msg_count].ts, sizeof(messages[msg_count].ts));
    messages[msg_count].src = src;
    strncpy(messages[msg_count].text, text, sizeof(messages[msg_count].text)-1);
    messages[msg_count].text[sizeof(messages[msg_count].text)-1] = 0;
    msg_count++;
    pthread_mutex_unlock(&msg_mutex);
}

/* Print and optionally clear stored messages */
void print_messages_and_optionally_clear(int clear_after) {
    pthread_mutex_lock(&msg_mutex);
    if (msg_count == 0) {
        printf(CLR_YELLOW "No messages stored.\n" CLR_RESET);
    } else {
        printf(CLR_MAGENTA "----- Stored Messages (%d) -----\n" CLR_RESET, msg_count);
        for (int i = 0; i < msg_count; ++i) {
            printf("%s %s: %s\n",
                   messages[i].ts,
                   (messages[i].src == SRC_ADMIN_UDP) ? "[ADMIN BROADCAST]" : "[ROUTED]",
                   messages[i].text);
        }
        printf(CLR_MAGENTA "-------------------------------\n" CLR_RESET);
        if (clear_after) {
            msg_count = 0;
        }
    }
    pthread_mutex_unlock(&msg_mutex);
}

/* UDP heartbeat sender */
void *heartbeat_sender(void *arg) {
    int udp_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sock < 0) { perror("udp sock"); pthread_exit(NULL); }

    struct sockaddr_in serv;
    memset(&serv,0,sizeof(serv));
    serv.sin_family = AF_INET;
    serv.sin_port = htons(UDP_PORT);
    serv.sin_addr.s_addr = inet_addr(SERVER_IP);

    char buf[BUF_SIZE];
    while (1) {
        snprintf(buf, sizeof(buf), "%s", CAMPUS);
        if (sendto(udp_sock, buf, strlen(buf), 0, (struct sockaddr*)&serv, sizeof(serv)) < 0) {
            perror("heartbeat sendto");
        } else {
            char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
            printf(CLR_CYAN "%s [<3] HEARTBEAT sent to server.\n" CLR_RESET, tbuf);
            fflush(stdout);
        }
        sleep(10);
    }
    close(udp_sock);
    pthread_exit(NULL);
}

/* TCP receive incoming routed messages */
void *tcp_receiver(void *arg) {
    char buf[BUF_SIZE];
    while (1) {
        memset(buf,0,sizeof(buf));
        ssize_t n = recv(tcp_sock, buf, sizeof(buf)-1, 0);
        if (n <= 0) {
            printf(CLR_RED "\n[TCP] Disconnected from server (recv <= 0)\n" CLR_RESET);
            close(tcp_sock);
            exit(0);
        }
        buf[n]=0;

        /* Print prominently */
        printf(CLR_GREEN
               "\n──────────────── Incoming Message ────────────────\n"
               "%s\n"
               "───────────────────────────────────────────────────\n" CLR_RESET, buf);
        fflush(stdout);

        /* Save to store */
        add_message(SRC_TCP, buf);
    }
    pthread_exit(NULL);
}

/* UDP broadcast listener for admin messages */
void *udp_listener(void *arg) {
    int udp_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_sock < 0) { perror("udp listener sock"); pthread_exit(NULL); }

    /* allow rebind quickly */
    int yes = 1;
    if (setsockopt(udp_sock, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) < 0) {
        perror("setsockopt SO_REUSEADDR");
    }

    struct sockaddr_in local;
    memset(&local,0,sizeof(local));
    local.sin_family = AF_INET;
    local.sin_port = htons(UDP_PORT);
    local.sin_addr.s_addr = INADDR_ANY;

    if (bind(udp_sock, (struct sockaddr*)&local, sizeof(local)) < 0) {
        perror("bind udp");
        close(udp_sock);
        pthread_exit(NULL);
    }

    char buf[BUF_SIZE];
    while (1) {
        memset(buf,0,sizeof(buf));
        ssize_t n = recvfrom(udp_sock, buf, sizeof(buf)-1, 0, NULL, NULL);
        if (n > 0) {
            buf[n]=0;
            char tbuf[32]; time_prefix(tbuf, sizeof(tbuf));
            printf(CLR_YELLOW "\n%s ===== ADMIN BROADCAST =====\n%s\n===========================\n" CLR_RESET, tbuf, buf);
            fflush(stdout);

            /* Save broadcast to message store */
            add_message(SRC_ADMIN_UDP, buf);
        }
    }
    close(udp_sock);
    pthread_exit(NULL);
}

int main() {
    printf("Enter Campus Name: ");
    if (!fgets(CAMPUS, sizeof(CAMPUS), stdin)) return 0;
    size_t ln = strlen(CAMPUS); if (ln && CAMPUS[ln-1]=='\n') CAMPUS[ln-1]=0;

    printf("Enter Password: ");
    if (!fgets(PASS, sizeof(PASS), stdin)) return 0;
    ln = strlen(PASS); if (ln && PASS[ln-1]=='\n') PASS[ln-1]=0;

    tcp_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (tcp_sock < 0) { perror("socket"); return 1; }

    struct sockaddr_in serv;
    memset(&serv,0,sizeof(serv));
    serv.sin_family = AF_INET;
    serv.sin_port = htons(TCP_PORT);
    serv.sin_addr.s_addr = inet_addr(SERVER_IP);

    if (connect(tcp_sock, (struct sockaddr*)&serv, sizeof(serv)) < 0) { perror("connect"); close(tcp_sock); return 1; }

    /* send auth "Campus:Password" */
    char auth[BUF_SIZE];
    snprintf(auth, sizeof(auth), "%s:%s", CAMPUS, PASS);
    if (send(tcp_sock, auth, strlen(auth), 0) < 0) {
        perror("send auth");
        close(tcp_sock);
        return 1;
    }

    char resp[BUF_SIZE];
    memset(resp,0,sizeof(resp));
    ssize_t n = recv(tcp_sock, resp, sizeof(resp)-1, 0);
    if (n <= 0) { printf("No response from server\n"); close(tcp_sock); return 1; }
    resp[n]=0;

    if (strcmp(resp, "AUTH_OK") != 0) {
        printf(CLR_RED "Authentication failed: %s\n" CLR_RESET, resp);
        close(tcp_sock);
        return 0;
    }

    printf(CLR_GREEN "\n[✓] Connected to Central Server — Authentication Successful!\n" CLR_RESET);

    pthread_t t1,t2,t3;
    if (pthread_create(&t1, NULL, heartbeat_sender, NULL) != 0) { perror("pthread heartbeat"); return 1; }
    if (pthread_create(&t2, NULL, tcp_receiver, NULL) != 0) { perror("pthread tcp_receiver"); return 1; }
    if (pthread_create(&t3, NULL, udp_listener, NULL) != 0) { perror("pthread udp_listener"); return 1; }
    pthread_detach(t1); pthread_detach(t2); pthread_detach(t3);

    /* main UI loop */
    while (1) {
        printf(CLR_CYAN
            "\n=====================================================\n"
            "           === %s Campus Client ===\n"
            "=====================================================\n"
            "1. Send Message to Another Campus\n"
            "2. View Received Messages (and clear)\n"
            "3. Exit\n"
            "=====================================================\n"
            CLR_RESET, CAMPUS);

        printf("Choice: ");
        int ch = 0;
        if (scanf("%d", &ch) != 1) { while (getchar()!='\n'); continue; }
        while (getchar()!='\n'); /* flush newline */

        if (ch == 1) {
            char target[NAME_LEN], dept[64], message[512];
            printf("Target Campus: ");
            if (!fgets(target, sizeof(target), stdin)) continue;
            ln = strlen(target); if (ln && target[ln-1]=='\n') target[ln-1]=0;

            printf("Department: ");
            if (!fgets(dept, sizeof(dept), stdin)) continue;
            ln = strlen(dept); if (ln && dept[ln-1]=='\n') dept[ln-1]=0;

            printf("Message: ");
            if (!fgets(message, sizeof(message), stdin)) continue;
            ln = strlen(message); if (ln && message[ln-1]=='\n') message[ln-1]=0;

            char packet[BUF_SIZE];
            snprintf(packet, sizeof(packet), "send %s %s %s", target, dept, message);
            if (send(tcp_sock, packet, strlen(packet), 0) < 0) {
                perror("send");
            } else {
                printf(CLR_GREEN "Message sent successfully!\n" CLR_RESET);
                fflush(stdout);
            }
        } else if (ch == 2) {
            /* show stored messages and clear them afterwards */
            print_messages_and_optionally_clear(1);
        } else if (ch == 3) {
            close(tcp_sock);
            printf(CLR_YELLOW "Exiting.\n" CLR_RESET);
            exit(0);
        } else {
            printf(CLR_YELLOW "Option not implemented. Please choose 1, 2 or 3.\n" CLR_RESET);
        }
    }

    return 0;
}
