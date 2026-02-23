package bigdata.transformations.filters;

import bigdata.objects.AssetFeatures;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

/**
 * Logic to exclude assets that do not have enough data to calculate features.
 */
public class NullAssetFeatureFilter implements Function<Tuple2<String, AssetFeatures>, Boolean> {
    private static final long serialVersionUID = 475927800572427153L;
    
    
 // Keep the record only if AssetFeature is no null
    
	@Override
    public Boolean call(Tuple2<String, AssetFeatures> tuple) {
        
        return tuple._2 != null;
    }
}