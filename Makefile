# PS5 Download Manager — Makefile
# Requires: PS5_PAYLOAD_SDK pointing to a ps5-payload-sdk installation
#           that contains toolchain/prospero.mk and target/lib/libcurl.a

PS5_PAYLOAD_SDK ?= /opt/ps5-payload-sdk

ifndef PS5_PAYLOAD_SDK
$(error PS5_PAYLOAD_SDK is undefined. Export it before running make.)
endif

include $(PS5_PAYLOAD_SDK)/toolchain/prospero.mk

BIN   := ps5_download_manager.elf
SRCS  := main.c

CFLAGS += -O2 -Wall -Wextra -pthread \
          -I$(PS5_PAYLOAD_SDK)/target/include \
          -I$(PS5_PAYLOAD_SDK)/target/include_bsd

LDADD  += -L$(PS5_PAYLOAD_SDK)/target/lib \
          -lcurl -lmbedtls -lmbedx509 -lmbedcrypto \
          -lpthread -lkernel_sys

.PHONY: all clean

all: $(BIN)

clean:
	rm -f $(BIN) *.o
