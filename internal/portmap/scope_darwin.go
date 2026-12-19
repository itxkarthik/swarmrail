package portmap

import "syscall"

// ifScope marks a default route bound to one interface, not the system's.
const ifScope = syscall.RTF_IFSCOPE
