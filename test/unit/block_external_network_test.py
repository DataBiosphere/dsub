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
"""Tests that --block-external-network reaches the Batch user container."""

import unittest

from dsub.lib import job_model
from dsub.providers import google_batch

# The user-command runnable is the only one that runs this image. The other
# runnables run in the Cloud SDK image.
_USER_IMAGE = 'gcr.io/test/image:latest'


def _create_batch_request(**resource_args):
  """Builds the Batch request for a minimal job with the given resources."""
  job_metadata = {
      'script': job_model.Script('test.sh', 'echo hello'),
      'job-id': 'test-job-id',
      'job-name': 'test-job-name',
      'user-id': 'test-user',
      'user-project': 'test-project',
      'dsub-version': '1-0-0',
  }
  job_params = {}
  job_model.ensure_job_params_are_complete(job_params)
  task_params = {
      'labels': set(),
      'envs': set(),
      'inputs': set(),
      'outputs': set(),
      'input-recursives': set(),
      'output-recursives': set(),
  }
  task_resources = job_model.Resources(
      logging_path=job_model.LoggingParam('gs://test-bucket/logs.log',
                                          'google-cloud-storage'))
  task_descriptor = job_model.TaskDescriptor({}, task_params, task_resources)
  job_resources = job_model.Resources(
      image=_USER_IMAGE, **resource_args)
  job_descriptor = job_model.JobDescriptor(job_metadata, job_params,
                                           job_resources, [task_descriptor])

  provider = google_batch.GoogleBatchJobProvider(
      dry_run=True, project='test-project', location='us-central1')
  return provider._create_batch_request(job_descriptor)


def _runnables(request):
  return request.job.task_groups[0].task_spec.runnables


def _user_container(request):
  """Returns the container of the user-command runnable."""
  containers = [
      r.container for r in _runnables(request)
      if r.container.image_uri == _USER_IMAGE
  ]
  assert len(containers) == 1, containers
  return containers[0]


class BlockExternalNetworkTest(unittest.TestCase):

  def test_only_the_user_command_is_blocked(self):
    runnables = _runnables(_create_batch_request(block_external_network=True))

    blocked_images = [
        r.container.image_uri
        for r in runnables
        if r.container.block_external_network
    ]
    self.assertEqual([_USER_IMAGE], blocked_images)

  def test_nothing_is_blocked_by_default(self):
    runnables = _runnables(_create_batch_request())

    self.assertFalse(any(r.container.block_external_network for r in runnables))

  def test_flag_keeps_the_gpu_option(self):
    request = _create_batch_request(
        block_external_network=True, accelerator_type='nvidia-tesla-a100')
    container = _user_container(request)

    self.assertTrue(container.block_external_network)
    self.assertEqual('--gpus all', container.options)


if __name__ == '__main__':
  unittest.main()
