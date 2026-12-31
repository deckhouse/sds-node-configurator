/*
Copyright 2026 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

/* Printed percentages of LVM for thin pool data, metadata and thin volumes,
 * taken from the system libdevmapper: dm_make_percent and
 * dm_percent_to_round_float(…, 2), the pair lvm2 prints Data% and Meta% with.
 * Output lines:
 *   lib <dm_get_library_version>
 *   units N k printed          numerator k, denominator N (data blocks, metadata blocks)
 *   sectors S c k printed      thin volume of S sectors in a pool of chunk c sectors:
 *                              numerator k*c, denominator ceil(S/c)*c (lvm2 lib/metadata/lv.c)
 *
 * libdevmapper-percent.txt is its output:
 *   cc -O2 -o percent libdevmapper-percent.c /usr/lib/x86_64-linux-gnu/libdevmapper.so.1.02.1
 *   ./percent > libdevmapper-percent.txt
 */
#include <stdio.h>
#include <stdint.h>
#include <string.h>
#include <stdlib.h>
typedef int32_t dm_percent_t;
dm_percent_t dm_make_percent(uint64_t numerator, uint64_t denominator);
float dm_percent_to_round_float(dm_percent_t percent, unsigned digits);
int dm_get_library_version(char *version, size_t size);
static int shown(uint64_t n, uint64_t d) {
  char b[32]; snprintf(b, sizeof b, "%.2f", dm_percent_to_round_float(dm_make_percent(n, d), 2));
  char *x = strchr(b, '.'); *x = 0; return atoi(b) * 100 + atoi(x + 1);
}
static void units(uint64_t N, uint64_t k) { printf("units %llu %llu %d\n", (unsigned long long)N, (unsigned long long)k, shown(k, N)); }
static void sectors(uint64_t S, uint64_t c, uint64_t k) {
  uint64_t D = ((S + c - 1) / c) * c;
  printf("sectors %llu %llu %llu %d\n", (unsigned long long)S, (unsigned long long)c, (unsigned long long)k, shown(k * c, D));
}
int main(void) {
  char v[64]; dm_get_library_version(v, sizeof v); printf("lib %s\n", v);
  /* Every k of the small denominators, and of the ones next to the edges of the rule. */
  uint64_t all[] = {1, 2, 3, 7, 11, 64, 85, 100, 1023, 1024, 1025};
  for (unsigned i = 0; i < sizeof all / sizeof all[0]; i++)
    for (uint64_t k = 0; k <= all[i]; k++) units(all[i], k);
  /* Larger denominators: the ends and a sample in between. */
  uint64_t big[] = {4096, 9803, 9804, 10001, 65536, 1048576, 4161600};
  for (unsigned i = 0; i < sizeof big / sizeof big[0]; i++) {
    uint64_t N = big[i];
    for (uint64_t k = 0; k <= N; k++) {
      if (k <= 40 || k + 40 >= N || k % (N / 997 + 1) == 0) units(N, k);
    }
  }
  /* Thin volumes whose size is not a multiple of the chunk, in sectors. */
  uint64_t ki = 2; /* sectors per KiB */
  struct { uint64_t S, c; } vols[] = {
    {8 * 1024 * ki, 768 * ki},          /* 8 MiB in 768 KiB chunks: 11 chunks */
    {4 * 1024 * ki, 768 * ki},          /* 4 MiB in 768 KiB chunks: 6 chunks */
    {2049 * 1024 * ki, 64 * ki},        /* 2049 MiB in 64 KiB chunks */
    {2 * 1024 * 1024 * ki, 1015680 * ki}, /* 2 GiB in 991.875 MiB chunks: 3 chunks */
    {1001 * ki, 64 * ki},               /* 1001 KiB in 64 KiB chunks: 16 chunks */
  };
  for (unsigned i = 0; i < sizeof vols / sizeof vols[0]; i++) {
    uint64_t N = (vols[i].S + vols[i].c - 1) / vols[i].c;
    for (uint64_t k = 0; k <= N; k++) {
      if (N <= 2000 || k <= 40 || k + 40 >= N || k % (N / 997 + 1) == 0) sectors(vols[i].S, vols[i].c, k);
    }
  }
  return 0;
}
