import re

def replace_only_n_times(
  s: str,
  c: str,
  n: int =2,
):
  """
  Replace occurences of exactly n times of char c in a string.
  Using do while logic to cover overlapping matches.
  """
  replace_char = c
  sub_char = c if c != "\\" else "\\\\"
  prev_s = s
  while True:
    curr_s = re.sub(
      f"([^{sub_char}]){sub_char*n}([^{sub_char}]|$)",
      lambda x: x.group(0).replace(f"{replace_char*n}",""),
      prev_s,
    )
    if curr_s == prev_s:
      break
    else:
      prev_s = curr_s
  return curr_s