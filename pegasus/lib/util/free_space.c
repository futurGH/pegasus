#include <errno.h>
#include <sys/statvfs.h>

#include <caml/memory.h>
#include <caml/mlvalues.h>
#include <caml/signals.h>
#include <caml/unixsupport.h>

/* how many bytes can still be written to the disk that a file or folder is on. some
   file systems don't say, then it's as much as an int can be */
value pegasus_free_space(value path) {
  CAMLparam1(path);
  struct statvfs disk;
  int result, error;
  /* the string can move while others go on */
  char *copy = caml_stat_strdup(String_val(path));
  caml_enter_blocking_section();
  do {
    result = statvfs(copy, &disk);
    error = errno;
  } while (result == -1 && error == EINTR);
  caml_leave_blocking_section();
  caml_stat_free(copy);
  if (result == -1) caml_unix_error(error, "statvfs", path);
  if (disk.f_blocks == 0) CAMLreturn(Val_long(Max_long));
  CAMLreturn(Val_long((intnat)disk.f_bavail * (intnat)disk.f_frsize));
}
