#pragma once

#include <string>

#define DEBUG
//#define FIRST_TASK
#define SECOND_TASK

enum class PacketType {
    HopMsg,
    HopPacket
};

struct HopMsg {
    int hop;
    int value;
};

struct HopPacket {
    int hop;
    int dest;
    int value;
};

int mod(int a, int n);

void send_ring_shortest(int src, int dst, int value_to_send, int tag, int rank, int n, int left, int right, PacketType type);
