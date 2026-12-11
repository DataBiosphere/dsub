# Copyright 2026 Verily Life Sciences Inc. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Unit tests for the google_batch_operations helpers."""

import unittest

from dsub.providers import google_batch_operations


def _build_runnable(**kwargs):
  return google_batch_operations.build_runnable(
      run_in_background=False,
      always_run=False,
      environment=None,
      image_uri='ubuntu',
      entrypoint='/bin/bash',
      volumes=[],
      commands=['-c', 'true'],
      options=None,
      **kwargs)


class BuildRunnableTest(unittest.TestCase):

  def test_block_external_network_is_set(self):
    runnable = _build_runnable(block_external_network=True)
    self.assertTrue(runnable.container.block_external_network)

  def test_external_network_is_not_blocked_by_default(self):
    runnable = _build_runnable()
    self.assertFalse(runnable.container.block_external_network)


if __name__ == '__main__':
  unittest.main()
