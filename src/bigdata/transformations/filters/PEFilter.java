package bigdata.transformations.filters;

import bigdata.objects.AssetFeatures;
import bigdata.objects.AssetMetadata;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

public class PEFilter implements Function<Tuple2<String, Tuple2<AssetFeatures, AssetMetadata>>, Boolean>{
	
	private static final long serialVersionUID = -5853336498712097770L;
	private final double threshold;

    public PEFilter(double threshold) {
        this.threshold = threshold;
    }
    
    @Override
    public Boolean call(Tuple2<String, Tuple2<AssetFeatures, AssetMetadata>> input) {
        // Access the metadata
        AssetMetadata metadata = input._2._2;
        
        // Return true if the asset meets criteria
        return metadata.getPriceEarningRatio() < this.threshold;
    }

}
