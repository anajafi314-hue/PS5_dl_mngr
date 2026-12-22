# PS5 Download Manager — Minimal Makefile

PS5_PAYLOAD_SDK ?= /opt/ps5-payload-sdk

ifdef PS5_PAYLOAD_SDK
include $(PS5_PAYLOAD_SDK)/toolchain/prospero.mk
else
$(error PS5_PAYLOAD_SDK is undefined)
endif

ELF := ps5_download_manager.elf
CFLAGS := -Wall -Wextra -O2 -pthread
LDLIBS := -lcurl -lmbedtls -lmbedx509 -lmbedcrypto -lpthread -lkernel_sys

all: $(ELF)

$(ELF): main.c
	$(CC) $(CFLAGS) -o $@ $^ $(LDLIBS)

clean:
	rm -f $(ELF) *.o
