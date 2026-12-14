//go:build darwin && cgo

package metrics

/*
#include <mach/mach.h>

static mach_vm_size_t current_resident_size(void) {
	struct mach_task_basic_info info;
	mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
	if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
	              (task_info_t)&info, &count) != KERN_SUCCESS) {
		return 0;
	}
	return info.resident_size;
}
*/
import "C"

func currentRSS() (uint64, bool) {
	bytes := uint64(C.current_resident_size())
	return bytes, bytes > 0
}
