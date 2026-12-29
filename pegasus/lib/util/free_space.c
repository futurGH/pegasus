#include <errno.h>
#include <sys/statvfs.h>

#include <caml/memory.h>
#include <caml/mlvalues.h>
#include <caml/unixsupport.h>

/* how many bytes can still be written to the disk that a file or folder is on */
value pegasus_free_space(value path) {
  CAMLparam1(path);
  struct statvfs disk;
  int result;
  do {
    result = statvfs(String_val(path), &disk);
  } while (result == -1 && errno == EINTR);
  if (result == -1) caml_uerror("statvfs", path);
  CAMLreturn(Val_long((intnat)disk.f_bavail * (intnat)disk.f_frsize));
}
