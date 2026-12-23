/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.core.spi.fs;

import static org.apache.accumulo.core.util.LazySingletons.RANDOM;

import java.util.Set;

import com.google.common.base.Preconditions;

public class PartitioningVolumeChooser extends RandomVolumeChooser {

  public static final String RADIX_PROP = "volume.chooser.random.suffix.radix";
  public static final String NUMERALS_PROP = "volume.chooser.random.suffix.numerals";

  @Override
  public String choose(VolumeChooserEnvironment env, Set<String> options) {

    var random = RANDOM.get();

    var conf = env.getServiceEnv().getConfiguration();

    String suffix = null;
    String radixStr = conf.getCustom(RADIX_PROP);
    String numeralsStr = conf.getCustom(NUMERALS_PROP);

    if (radixStr != null && numeralsStr != null) {
      int radix = Integer.parseInt(radixStr);
      int numerals = Integer.parseInt(numeralsStr);
      Preconditions.checkArgument(radix > 1, "Illegal radix : " + radix);
      Preconditions.checkArgument(numerals > 0, "Illegal numerals : " + numerals);
      StringBuilder suffixBuilder = new StringBuilder();
      for (int i = 0; i < numerals; i++) {
        suffixBuilder.append(Integer.toString(random.nextInt(radix), radix));
      }
      suffix = suffixBuilder.toString();
    }

    var option = super.choose(env, options);
    if (suffix == null) {
      return option;
    } else if (option.endsWith("/")) {
      return option + suffix;
    } else {
      return option + "/" + suffix;
    }
  }
}
