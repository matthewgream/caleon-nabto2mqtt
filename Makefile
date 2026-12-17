#
# sudo apt install libmosquitto-dev libcjson-dev curl unzip
#
# The Nabto 4 client library (libnabto_client_api.so, x86-64) and its header are Nabto's: fetched from Nabto's GitHub and checked
# (make nabto), never committed. Linux x86-64 only: Nabto's release has no armhf build.
#

CC=gcc
CFLAGS_INCLUDE=-isystem nabto
CFLAGS_OPT_COMMON=-Wall -Wextra -Wpedantic -O3 -fstack-protector-strong
CFLAGS_OPT_STRICT=\
    -Wstrict-prototypes -Wold-style-definition \
    -Wno-cast-align -Wcast-qual -Wconversion \
    -Wfloat-equal -Wformat=2 -Wformat-security \
    -Winit-self -Wjump-misses-init -Wlogical-op -Wmissing-include-dirs \
    -Wnested-externs -Wpointer-arith -Wredundant-decls -Wshadow \
    -Wstrict-overflow=2 -Wswitch-default \
    -Wswitch-enum -Wundef -Wunreachable-code -Wunused \
    -Wwrite-strings -Wno-stringop-truncation
CFLAGS=$(CFLAGS_INCLUDE) $(CFLAGS_OPT_COMMON) $(CFLAGS_OPT_STRICT)
LIB_DIR = /usr/local/lib/caleon-nabto2mqtt
LDFLAGS=-Lnabto -lnabto_client_api -Wl,-rpath,$(LIB_DIR) -lmosquitto -lcjson -lm
SOURCES=include/mqtt_linux.h include/config_linux.h include/request_linux.h
TARGET = caleon-nabto2mqtt
HOSTNAME = $(shell hostname)
CFG_SRC := $(if $(wildcard $(TARGET).$(HOSTNAME).cfg),$(TARGET).$(HOSTNAME).cfg,$(TARGET).cfg)
.DEFAULT_GOAL := $(TARGET)

##

# Nabto's: the client library from its nabto-cli release (v1.3.0), the header from its Nabto 4 Python wrapper (at a fixed commit)
NABTO_LIB_URL = https://github.com/nabto/nabto-cli/releases/download/v1.3.0/nabto-cli-linux.zip
NABTO_LIB_SHA256 = 952b1eafb01d42eaaec69c35256313f07b955b1023c08e53bcfd002915053d1c
NABTO_HEADER_URL = https://raw.githubusercontent.com/nabto/nabto4-python-wrapper/8ab0cb550d3d8eb9f16148283daa042cf9d1fbc5/extension/linux64/include/nabto_client_api.h
NABTO_HEADER_SHA256 = 1916592cb5857c65a463e6906347b31224c336f14e5947f9346050172083cddb
NABTO = nabto/libnabto_client_api.so nabto/nabto_client_api.h
define fetch_checked
	mkdir -p nabto
	curl -sSL --fail -o $@.part $(1)
	echo "$(2)  $@.part" | sha256sum -c --quiet
	mv $@.part $@
endef
nabto/nabto-cli-linux.zip:
	$(call fetch_checked,$(NABTO_LIB_URL),$(NABTO_LIB_SHA256))
nabto/libnabto_client_api.so: nabto/nabto-cli-linux.zip
	unzip -o -j -q $< nabto-cli-linux/libnabto_client_api.so -d nabto
	touch $@
nabto/nabto_client_api.h:
	$(call fetch_checked,$(NABTO_HEADER_URL),$(NABTO_HEADER_SHA256))
nabto: $(NABTO)

$(TARGET): $(TARGET).c $(SOURCES) $(NABTO)
	$(CC) $(CFLAGS) -o $(TARGET) $(TARGET).c $(LDFLAGS)
all: $(TARGET)
clean:
	rm -f $(TARGET)
distclean: clean
	rm -rf nabto
format:
	clang-format-19 -i $(TARGET).c
# from here: the library beside it, the interface here, a profile of its own in nabto/home
test: $(TARGET)
	LD_LIBRARY_PATH=nabto ./$(TARGET) --config $(CFG_SRC) --debug true --nabto-interface unabto_queries.xml --nabto-home $(CURDIR)/nabto/home
DEV_PACKAGES=libmosquitto-dev libcjson-dev curl unzip
install-dev:
	apt install -y $(DEV_PACKAGES)
remove-dev:
	apt purge -y libmosquitto-dev libcjson-dev

.PHONY: all clean distclean format test nabto install-dev remove-dev

##

DEFAULT_DIR = /etc/default
TARGET_DIR = /usr/local/bin
SHARE_DIR = /usr/local/share/caleon-nabto2mqtt
SYSTEMD_DIR = /etc/systemd/system
define stop_systemd_service
	-systemctl stop $(1) 2>/dev/null || true
endef
define install_systemd_service
	-systemctl disable $(2) 2>/dev/null || true
	cp $(1).service $(SYSTEMD_DIR)/$(2).service
	systemctl daemon-reload
	systemctl enable $(2)
	systemctl start $(2) || echo "Warning: Failed to start $(2)"
endef
install_systemd_service: $(TARGET).service
	$(call install_systemd_service,$(TARGET),$(TARGET))
# 600: the host's config names the controller (which takes anyone on its LAN)
install_default: $(CFG_SRC)
	@echo "installing config from $(CFG_SRC)"
	install -m 600 $(CFG_SRC) $(DEFAULT_DIR)/$(TARGET)
install_target: $(TARGET)
	$(call stop_systemd_service,$(TARGET))
	install -d $(LIB_DIR) $(SHARE_DIR)
	install -m 644 nabto/libnabto_client_api.so $(LIB_DIR)/
	install -m 644 unabto_queries.xml $(SHARE_DIR)/
	cp $(TARGET) $(TARGET_DIR)/$(TARGET)
install: install_target install_default install_systemd_service
restart:
	systemctl restart $(TARGET)
.PHONY: install install_target install_default install_systemd_service restart
