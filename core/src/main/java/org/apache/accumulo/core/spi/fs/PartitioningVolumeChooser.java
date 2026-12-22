package org.apache.accumulo.core.spi.fs;

import com.google.common.base.Preconditions;

import java.util.Set;

import static org.apache.accumulo.core.util.LazySingletons.RANDOM;

public class PartitioningVolumeChooser extends RandomVolumeChooser {

    public static final String RADIX_PROP = "volume.chooser.random.suffix.radix";
    public static final String NUMERALS_PROP = "volume.chooser.random.suffix.numerals";

    @Override
    public String choose(VolumeChooserEnvironment env, Set<String> options) {

        var random = RANDOM.get();

        var conf = env.getServiceEnv().getConfiguration();

        String suffix=null;
        String radixStr = conf.getCustom(RADIX_PROP);
        String numeralsStr = conf.getCustom(NUMERALS_PROP);

        if(radixStr != null && numeralsStr != null){
            int radix = Integer.parseInt(radixStr);
            int numerals = Integer.parseInt(numeralsStr);
            Preconditions.checkArgument(radix > 1, "Illegal radix : "+radix);
            Preconditions.checkArgument(numerals > 0, "Illegal numerals : "+numerals);
            StringBuilder suffixBuilder =  new StringBuilder();
            for(int i = 0; i<numerals;i++){
                suffixBuilder.append(Integer.toString(random.nextInt(radix), radix));
            }
            suffix = suffixBuilder.toString();
        }

        var option = super.choose(env, options);
        if(suffix == null){
            return option;
        }else if(option.endsWith("/")){
            return option+suffix;
        }else{
            return option+"/"+suffix;
        }
    }
}
