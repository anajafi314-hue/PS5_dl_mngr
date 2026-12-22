# PS5 Download Manager — Makefile

PS5_PAYLOAD_SDK ?= /opt/ps5-payload-sdk

ifndef PS5_PAYLOAD_SDK
$(error PS5_PAYLOAD_SDK is undefined. Export it before running make.)
endif

include $(PS5_PAYLOAD_SDK)/toolchain/prospero.mk

TARGET := ps5_download_manager.elf
OBJS   := main.o

CFLAGS += -O2 -Wall -Wextra -pthread
LDADD  += -lcurl -lmbedtls -lmbedx509 -lmbedcrypto -lpthread -lkernel_sys

.PHONY: all clean

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) $(LDFLAGS) -o $@ $^ $(LDADD)

%.o: %.c
	$(CC) $(CFLAGS) -c -o $@ $<

clean:
	rm -f $(TARGET) $(OBJS)
